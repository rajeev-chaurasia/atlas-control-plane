package reconcile

import (
	"fmt"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fence"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
)

const GPUResource = corev1.ResourceName("nvidia.com/gpu")

// ObjectName is deterministic in the job and attempt, which is what makes a
// repeated create after a crash collide with the first instead of making a
// second workload.
func ObjectName(j store.Job) string {
	return fmt.Sprintf("%s-%s-a%d", j.Spec.Name, j.ID[len(j.ID)-12:], j.Attempt)
}

func meta(j store.Job, f int64) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:      ObjectName(j),
		Namespace: j.Namespace,
		Labels: map[string]string{
			fence.LabelManaged: "true",
			fence.LabelTenant:  j.TenantID,
			fence.LabelJob:     j.ID,
			fence.LabelAttempt: strconv.Itoa(j.Attempt),
			fence.LabelShard:   strconv.Itoa(j.Shard),
		},
		Annotations: map[string]string{
			fence.AnnFence: strconv.FormatInt(f, 10),
			fence.AnnKey:   j.Spec.IdempotencyKey,
		},
	}
}

func podSpec(j store.Job, restart corev1.RestartPolicy, place Placement) corev1.PodTemplateSpec {
	sp := j.Spec
	res := corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(int64(sp.CPUMillis), resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(int64(sp.MemoryMiB)<<20, resource.BinarySI),
	}
	limits := res.DeepCopy()
	var tolerations []corev1.Toleration
	if sp.GPUs > 0 {
		q := *resource.NewQuantity(int64(sp.GPUs), resource.DecimalSI)
		res[GPUResource] = q
		limits[GPUResource] = q
		tolerations = append(tolerations, corev1.Toleration{Key: string(GPUResource), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule})
	}
	tolerations = append(tolerations, place.Tolerations...)
	labels := map[string]string{
		fence.LabelManaged: "true",
		fence.LabelTenant:  j.TenantID,
		fence.LabelJob:     j.ID,
		fence.LabelAttempt: strconv.Itoa(j.Attempt),
	}
	no := false
	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: sp.PodAnnotations},
		Spec: corev1.PodSpec{
			RestartPolicy:                restart,
			PriorityClassName:            "atlas-" + string(sp.Priority),
			AutomountServiceAccountToken: &no,
			Tolerations:                  tolerations,
			NodeSelector:                 place.NodeSelector,
			Containers: []corev1.Container{{
				Name:    "main",
				Image:   sp.Image,
				Command: sp.Command,
				Args:    sp.Args,
				Env: []corev1.EnvVar{
					{Name: "ATLAS_JOB_ID", Value: j.ID},
					{Name: "ATLAS_ATTEMPT", Value: strconv.Itoa(j.Attempt)},
					{Name: "ATLAS_IDEMPOTENCY_KEY", Value: sp.IdempotencyKey},
				},
				Resources: corev1.ResourceRequirements{Requests: res, Limits: limits},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: &no,
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
			}},
		},
	}
}

func trainingJob(j store.Job, f int64, place Placement) *batchv1.Job {
	zero := int32(0)
	ttl := int32(3600)
	tpl := podSpec(j, corev1.RestartPolicyNever, place)
	return &batchv1.Job{
		ObjectMeta: meta(j, f),
		Spec: batchv1.JobSpec{
			// Retries belong to Atlas, which counts them against the job's
			// attempts and re-admits through the queue. A Kubernetes-level
			// retry would hold the GPU outside that accounting.
			BackoffLimit:            &zero,
			TTLSecondsAfterFinished: &ttl,
			Template:                tpl,
		},
	}
}

func inference(j store.Job, f int64, place Placement) (*appsv1.Deployment, *corev1.Service) {
	replicas := int32(j.Spec.Replicas)
	deadline := int32(600)
	tpl := podSpec(j, corev1.RestartPolicyAlways, place)
	c := &tpl.Spec.Containers[0]
	c.Ports = []corev1.ContainerPort{{Name: "http", ContainerPort: int32(j.Spec.Port)}}
	c.ReadinessProbe = &corev1.Probe{
		ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromString("http")}},
		PeriodSeconds: 5,
	}
	sel := map[string]string{fence.LabelJob: j.ID, fence.LabelAttempt: strconv.Itoa(j.Attempt)}
	d := &appsv1.Deployment{
		ObjectMeta: meta(j, f),
		Spec: appsv1.DeploymentSpec{
			Replicas:                &replicas,
			ProgressDeadlineSeconds: &deadline,
			Selector:                &metav1.LabelSelector{MatchLabels: sel},
			Template:                tpl,
		},
	}
	svc := &corev1.Service{
		ObjectMeta: meta(j, f),
		Spec: corev1.ServiceSpec{
			Selector: sel,
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("http")}},
		},
	}
	return d, svc
}

// Tenant namespace objects. The quota repeats Atlas's own GPU quota inside
// Kubernetes, so a bug in admission is caught by the API server rather than
// becoming a tenant running over its share.
func tenantObjects(t store.Tenant) (*corev1.Namespace, *corev1.ResourceQuota) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   t.Namespace,
		Labels: map[string]string{fence.LabelManaged: "true", fence.LabelTenant: t.ID, fence.LabelShard: strconv.Itoa(spec.ShardOf(t.ID))},
	}}
	q := *resource.NewQuantity(int64(t.GPUQuota), resource.DecimalSI)
	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "atlas-gpu", Namespace: t.Namespace, Labels: map[string]string{fence.LabelManaged: "true"}},
		Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
			corev1.ResourceName("requests." + string(GPUResource)): q,
		}},
	}
	return ns, rq
}
