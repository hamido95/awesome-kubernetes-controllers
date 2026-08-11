package main

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

func main() {

	config, err := rest.InClusterConfig()
	if err != nil {
		panic(err.Error())
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		panic(err.Error())
	}

	podListWatcher := cache.NewListWatchFromClient(clientset.CoreV1().RESTClient(), "pods", corev1.NamespaceAll, fields.Everything())

	queue := workqueue.NewRateLimitingQueue(workqueue.DefaultControllerRateLimiter())

	informer := cache.NewSharedIndexInformer(podListWatcher, &corev1.Pod{}, 0, cache.Indexers{})

	informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			key, err := cache.MetaNamespaceKeyFunc(obj)
			if err == nil {
				queue.Add(key)
			}
		},
		UpdateFunc: func(old interface{}, new interface{}) {
			key, err := cache.MetaNamespaceKeyFunc(new)
			if err == nil {
				queue.Add(key)
			}
		},
		DeleteFunc: func(obj interface{}) {
			key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
			if err == nil {
				queue.Add(key)
			}
		},
	})

	stopCh := make(chan struct{})
	defer close(stopCh)

	defer runtime.HandleCrash()
	defer queue.ShutDown()

	fmt.Println("Starting controller...")

	go informer.Run(stopCh)

	if !cache.WaitForCacheSync(stopCh, informer.HasSynced) {
		panic("timeout waiting for cache to sync")
	}

	controller := &Controller{
		clientset: clientset,
		queue:     queue,
		informer:  informer,
	}

	controller.Run(2, stopCh)
}

type Controller struct {
	clientset *kubernetes.Clientset
	queue     workqueue.RateLimitingInterface
	informer  cache.SharedIndexInformer
}

func (c *Controller) Run(threadiness int, stopCh chan struct{}) {
	for i := 0; i < threadiness; i++ {
		go func() {
			for c.processNextItem() {
			}
		}()
	}
	<-stopCh
}

func (c *Controller) processNextItem() bool {
	item, shutdown := c.queue.Get()
	if shutdown {
		return false
	}

	defer c.queue.Done(item)

	key := item.(string)

	err := c.reconcile(key)
	if err != nil {
		fmt.Printf("Error reconciling %s: %v\n", key, err)
		c.queue.AddRateLimited(key)
	} else {
		c.queue.Forget(key)
	}
	return true
}

func (c *Controller) reconcile(key string) error {
	fmt.Printf("reconciling %s\n", key)

	obj, exists, err := c.informer.GetIndexer().GetByKey(key)
	if err != nil {
		return err
	}

	if !exists {
		fmt.Printf("pod %s was deleted\n", key)
		return nil
	}

	pod := obj.(*corev1.Pod)

	fmt.Printf("Pod %s has phase %s\n", pod.Name, pod.Status.Phase)
	if pod.Status.Phase == corev1.PodPending {
		fmt.Printf("Pod %s is pending\n", pod.Name)
	}
	return nil
}
