// Package fence carries a shard's lease fence into Kubernetes, so that the
// API server itself refuses a write from a controller that lost its shard.
//
// Postgres already refuses a stale fence, but a controller that paused
// between claiming an object in Postgres and writing it to Kubernetes would
// still reach the cluster. Each shard therefore has a ConfigMap holding its
// current fence, a new holder raises it before writing anything, and a
// ValidatingAdmissionPolicy rejects any create or update by the controller
// whose fence annotation is lower than that ConfigMap's value.
package fence

import (
	"context"
	"fmt"
	"strconv"

	admv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/yaml"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
)

const (
	LabelManaged  = "atlas.dev/managed"
	LabelTenant   = "atlas.dev/tenant"
	LabelJob      = "atlas.dev/job"
	LabelAttempt  = "atlas.dev/attempt"
	LabelShard    = "atlas.dev/shard"
	AnnFence      = "atlas.dev/fence"
	AnnKey        = "atlas.dev/idempotency-key"
	TenantPrefix  = "tenant-"
	SystemNS      = "atlas-system"
	ControllerSA  = "atlas-controller"
	configMapBase = "atlas-fence-"
)

func ConfigMapName(shard int) string { return fmt.Sprintf("%s%d", configMapBase, shard) }

func Username(ns string) string {
	return "system:serviceaccount:" + ns + ":" + ControllerSA
}

var ErrSuperseded = fmt.Errorf("a newer fence is already recorded for this shard")

// Raise sets the shard's recorded fence to f. It fails with ErrSuperseded if
// the recorded fence is already higher, which means another controller won
// the shard after this one did.
func Raise(ctx context.Context, kube kubernetes.Interface, ns string, shard int, f int64) error {
	name := ConfigMapName(shard)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cm, err := kube.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err = kube.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: map[string]string{LabelManaged: "true"}},
				Data:       map[string]string{"fence": strconv.FormatInt(f, 10)},
			}, metav1.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		cur, _ := strconv.ParseInt(cm.Data["fence"], 10, 64)
		if cur > f {
			return ErrSuperseded
		}
		if cur == f {
			return nil
		}
		cm.Data["fence"] = strconv.FormatInt(f, 10)
		_, err = kube.CoreV1().ConfigMaps(ns).Update(ctx, cm, metav1.UpdateOptions{})
		return err
	})
}

// Policies returns the admission policies and bindings that enforce fences,
// with the controller identified by its service account in ns. The Helm chart
// ships the same objects, rendered by `atlasctl fence-policy`, and a test
// keeps the two identical.
func Policies(ns string) ([]*admv1.ValidatingAdmissionPolicy, []*admv1.ValidatingAdmissionPolicyBinding) {
	fail := admv1.Fail
	controllerOnly := []admv1.MatchCondition{{
		Name:       "atlas-controller-only",
		Expression: fmt.Sprintf("request.userInfo.username == '%s'", Username(ns)),
	}}
	workloads := &admv1.MatchResources{ResourceRules: []admv1.NamedRuleWithOperations{
		rule("batch", "jobs", admv1.Create, admv1.Update),
		rule("apps", "deployments", admv1.Create, admv1.Update),
		rule("", "services", admv1.Create, admv1.Update),
	}}

	shardFence := &admv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "atlas-fence"},
		Spec: admv1.ValidatingAdmissionPolicySpec{
			FailurePolicy:    &fail,
			ParamKind:        &admv1.ParamKind{APIVersion: "v1", Kind: "ConfigMap"},
			MatchConstraints: workloads,
			MatchConditions:  controllerOnly,
			Validations: []admv1.Validation{{
				Expression: "has(object.metadata.annotations) && '" + AnnFence + "' in object.metadata.annotations && " +
					"int(object.metadata.annotations['" + AnnFence + "']) >= int(params.data.fence)",
				MessageExpression: "'stale fence: shard ' + object.metadata.labels['" + LabelShard + "'] + ' is at ' + params.data.fence",
				Reason:            ptr(metav1.StatusReasonForbidden),
			}},
		},
	}
	// Every write by the controller must name its shard and land in its
	// tenant's namespace; without a shard label no fence binding would match
	// and the write would pass unchecked.
	ownership := &admv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "atlas-ownership"},
		Spec: admv1.ValidatingAdmissionPolicySpec{
			FailurePolicy:    &fail,
			MatchConstraints: workloads,
			MatchConditions:  controllerOnly,
			Validations: []admv1.Validation{
				{
					Expression: "has(object.metadata.labels) && '" + LabelShard + "' in object.metadata.labels && '" + LabelTenant + "' in object.metadata.labels",
					Message:    "atlas objects must carry shard and tenant labels",
				},
				{
					Expression: "object.metadata.namespace == '" + TenantPrefix + "' + object.metadata.labels['" + LabelTenant + "']",
					Message:    "atlas objects must live in their tenant's namespace",
				},
			},
		},
	}
	// A fence may only rise, and the fence ConfigMaps may not be deleted,
	// since recreating one at a lower value would reopen the shard to every
	// stale holder.
	var names []string
	for s := 0; s < spec.Shards; s++ {
		names = append(names, ConfigMapName(s))
	}
	monotonic := &admv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "atlas-fence-monotonic"},
		Spec: admv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: &fail,
			MatchConstraints: &admv1.MatchResources{ResourceRules: []admv1.NamedRuleWithOperations{{
				ResourceNames: names,
				RuleWithOperations: admv1.RuleWithOperations{
					Operations: []admv1.OperationType{admv1.Update, admv1.Delete},
					Rule:       admv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}},
				},
			}}},
			Validations: []admv1.Validation{{
				Expression: "request.operation == 'UPDATE' && int(object.data.fence) >= int(oldObject.data.fence)",
				Message:    "a shard fence may only rise and may not be deleted",
			}},
		},
	}

	deny := []admv1.ValidationAction{admv1.Deny}
	bindings := []*admv1.ValidatingAdmissionPolicyBinding{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "atlas-ownership"},
			Spec:       admv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: "atlas-ownership", ValidationActions: deny},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "atlas-fence-monotonic"},
			Spec: admv1.ValidatingAdmissionPolicyBindingSpec{
				PolicyName: "atlas-fence-monotonic", ValidationActions: deny,
				MatchResources: &admv1.MatchResources{NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"kubernetes.io/metadata.name": ns},
				}},
			},
		},
	}
	notFound := admv1.DenyAction
	for s := 0; s < spec.Shards; s++ {
		bindings = append(bindings, &admv1.ValidatingAdmissionPolicyBinding{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("atlas-fence-%d", s)},
			Spec: admv1.ValidatingAdmissionPolicyBindingSpec{
				PolicyName: "atlas-fence",
				ParamRef: &admv1.ParamRef{
					Name: ConfigMapName(s), Namespace: ns, ParameterNotFoundAction: &notFound,
				},
				MatchResources: &admv1.MatchResources{ObjectSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{LabelShard: strconv.Itoa(s)},
				}},
				ValidationActions: deny,
			},
		})
	}
	return []*admv1.ValidatingAdmissionPolicy{shardFence, ownership, monotonic}, bindings
}

func rule(group, resource string, ops ...admv1.OperationType) admv1.NamedRuleWithOperations {
	return admv1.NamedRuleWithOperations{RuleWithOperations: admv1.RuleWithOperations{
		Operations: ops,
		Rule:       admv1.Rule{APIGroups: []string{group}, APIVersions: []string{"v1"}, Resources: []string{resource}},
	}}
}

func ptr[T any](v T) *T { return &v }

// Install creates or replaces the policies, for tests and for clusters
// without the chart.
func Install(ctx context.Context, kube kubernetes.Interface, ns string) error {
	pols, binds := Policies(ns)
	api := kube.AdmissionregistrationV1()
	for _, p := range pols {
		if _, err := api.ValidatingAdmissionPolicies().Create(ctx, p, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	for _, b := range binds {
		if _, err := api.ValidatingAdmissionPolicyBindings().Create(ctx, b, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	return nil
}

// YAML renders the policies as one multi-document manifest.
func YAML(ns string) ([]byte, error) {
	pols, binds := Policies(ns)
	var out []byte
	for _, p := range pols {
		p.TypeMeta = metav1.TypeMeta{APIVersion: "admissionregistration.k8s.io/v1", Kind: "ValidatingAdmissionPolicy"}
		b, err := yaml.Marshal(p)
		if err != nil {
			return nil, err
		}
		out = append(append(out, "---\n"...), b...)
	}
	for _, bd := range binds {
		bd.TypeMeta = metav1.TypeMeta{APIVersion: "admissionregistration.k8s.io/v1", Kind: "ValidatingAdmissionPolicyBinding"}
		b, err := yaml.Marshal(bd)
		if err != nil {
			return nil, err
		}
		out = append(append(out, "---\n"...), b...)
	}
	return out, nil
}
