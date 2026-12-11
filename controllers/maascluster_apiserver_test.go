package controllers

import (
	"context"
	"testing"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2/textlogger"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
	infrautil "github.com/spectrocloud/cluster-api-provider-maas/pkg/util"
)

type disconnectedClusterCache struct {
	clustercache.ClusterCache
}

func (disconnectedClusterCache) GetClient(context.Context, client.ObjectKey) (client.Client, error) {
	return nil, clustercache.ErrClusterNotConnected
}

// After a controller restart the cluster cache is not connected yet. With the control plane
// already initialized nothing else re-triggers the reconcile, so it must requeue itself.
func TestReconcileNormalRequeuesWhileAPIServerUnreachable(t *testing.T) {
	g := NewWithT(t)
	// Never dialled: the custom endpoint skips every MAAS DNS call.
	t.Setenv("MAAS_ENDPOINT", "http://192.0.2.1:5240/MAAS")
	t.Setenv("MAAS_API_KEY", "a:b:c")

	scheme := runtime.NewScheme()
	g.Expect(clusterv1.AddToScheme(scheme)).To(Succeed())
	g.Expect(infrav1beta1.AddToScheme(scheme)).To(Succeed())

	cluster := &clusterv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "poc", Namespace: "default", UID: "uid-poc"},
		Status: clusterv1.ClusterStatus{Initialization: clusterv1.ClusterInitializationStatus{
			ControlPlaneInitialized: ptr.To(true),
		}},
	}
	maasCluster := &infrav1beta1.MaasCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "poc",
			Namespace:   "default",
			Finalizers:  []string{infrav1beta1.ClusterFinalizer},
			Annotations: map[string]string{infrautil.CustomEndpointProvidedAnnotation: "true"},
		},
		Spec: infrav1beta1.MaasClusterSpec{
			DNSDomain:            "maas",
			ControlPlaneEndpoint: infrav1beta1.APIEndpoint{Host: "poc.example.net", Port: 443},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, maasCluster).Build()

	cs, err := scope.NewClusterScope(scope.ClusterScopeParams{
		Client:      c,
		Logger:      textlogger.NewLogger(textlogger.NewConfig()),
		Cluster:     cluster,
		MaasCluster: maasCluster,
		Tracker:     disconnectedClusterCache{},
	})
	g.Expect(err).ToNot(HaveOccurred())

	res, err := (&MaasClusterReconciler{}).reconcileNormal(context.TODO(), cs)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(res.RequeueAfter).To(BeNumerically(">", 0))

	cond := conditions.Get(maasCluster, infrav1beta1.APIServerAvailableCondition)
	g.Expect(cond).ToNot(BeNil())
	g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
}
