package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/r-hmuller/k8s-cr-operator/pkg/controller"
	"github.com/r-hmuller/k8s-cr-operator/pkg/types"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/workqueue"
)

func buildConfig() (*rest.Config, error) {
	if kc := os.Getenv("KUBECONFIG"); kc != "" {
		return clientcmd.BuildConfigFromFlags("", kc)
	}
	return rest.InClusterConfig()
}

func main() {
	zerolog.TimeFieldFormat = time.RFC3339
	log.Info().Msg("Starting k8s-cr-operator")

	cfg, err := buildConfig()
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to build Kubernetes config")
	}

	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create Kubernetes clientset")
	}
	dynClient, err := dynamic.NewForConfig(cfg)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create Kubernetes dynamic client")
	}

	reconciler := controller.NewReconciler(kubeClient, dynClient)
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()

	enqueueKey := func(ns, name string) {
		if ns != "" && name != "" {
			queue.Add(ns + "/" + name)
		}
	}

	// Dynamic informer for CheckpointWorkload CRs
	dynFactory := dynamicinformer.NewDynamicSharedInformerFactory(dynClient, 30*time.Second)
	cwInformer := dynFactory.ForResource(types.GVR).Informer()
	_, _ = cwInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if u, ok := obj.(*unstructured.Unstructured); ok {
				enqueueKey(u.GetNamespace(), u.GetName())
			}
		},
		UpdateFunc: func(_, newObj interface{}) {
			if u, ok := newObj.(*unstructured.Unstructured); ok {
				enqueueKey(u.GetNamespace(), u.GetName())
			}
		},
		DeleteFunc: func(obj interface{}) {
			if u, ok := obj.(*unstructured.Unstructured); ok {
				enqueueKey(u.GetNamespace(), u.GetName())
			}
		},
	})

	// Core Pod informer: react immediately (<100ms) when any owned Pod is deleted or fails!
	kubeFactory := informers.NewSharedInformerFactory(kubeClient, 30*time.Second)
	podInformer := kubeFactory.Core().V1().Pods().Informer()
	enqueuePodOwner := func(obj interface{}) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
			if !ok {
				return
			}
			pod, ok = tombstone.Obj.(*corev1.Pod)
			if !ok {
				return
			}
		}
		for _, ref := range pod.OwnerReferences {
			if ref.Kind == types.Kind {
				enqueueKey(pod.Namespace, ref.Name)
				return
			}
		}
	}
	_, _ = podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueuePodOwner,
		UpdateFunc: func(_, newObj interface{}) { enqueuePodOwner(newObj) },
		DeleteFunc: enqueuePodOwner,
	})

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Health endpoint for Kubernetes liveness/readiness probes
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	httpSrv := &http.Server{Addr: ":8081", Handler: mux}
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error().Err(err).Msg("Health server failed")
		}
	}()

	dynFactory.Start(ctx.Done())
	kubeFactory.Start(ctx.Done())

	if !cache.WaitForCacheSync(ctx.Done(), cwInformer.HasSynced, podInformer.HasSynced) {
		log.Fatal().Msg("Failed to sync Kubernetes informer caches")
	}
	log.Info().Msg("Informer caches synced; starting CheckpointWorkload reconciliation worker")

	go func() {
		for {
			key, shutdown := queue.Get()
			if shutdown {
				return
			}
			func(k string) {
				defer queue.Done(k)
				ns, name, err := cache.SplitMetaNamespaceKey(k)
				if err != nil {
					queue.Forget(k)
					return
				}
				requeueAfter, err := reconciler.Reconcile(ctx, ns, name)
				if err != nil {
					log.Warn().Err(err).Str("key", k).Msg("Reconcile error; requeueing")
					queue.AddRateLimited(k)
					return
				}
				queue.Forget(k)
				if requeueAfter > 0 {
					queue.AddAfter(k, requeueAfter)
				}
			}(key)
		}
	}()

	<-ctx.Done()
	log.Info().Msg("Shutting down k8s-cr-operator")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = httpSrv.Shutdown(shutdownCtx)
}
