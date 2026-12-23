package controller

import (
	"context"
	"log/slog"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// +kubebuilder:rbac:groups=any-agents.io,resources=agents;agentmcpservers;agentmcpservertooloverrides;agenthttpegresses;sessionpools,verbs=get;list;watch
// +kubebuilder:rbac:groups=any-agents.io,resources=agents/status;agentmcpservers/status;agenthttpegresses/status;sessionpools/status,verbs=update

// accepted keeps the Accepted condition of one configuration kind.
type accepted[T client.Object] struct {
	client     client.Client
	blank      func() T
	conditions func(T) *[]metav1.Condition
	// check returns why the object cannot be used.
	check func(context.Context, T) error
	// requeue re-runs check for what no watch reports.
	requeue time.Duration
}

// Reconcile implements reconcile.Reconciler.
func (a accepted[T]) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	o := a.blank()
	if err := a.client.Get(ctx, req.NamespacedName, o); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before := o.DeepCopyObject()
	condition := metav1.Condition{
		Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted",
		ObservedGeneration: o.GetGeneration(),
	}
	if err := a.check(ctx, o); err != nil {
		condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, "Refused", err.Error()
	}
	meta.SetStatusCondition(a.conditions(o), condition)
	result := ctrl.Result{RequeueAfter: a.requeue}
	if equality.Semantic.DeepEqual(before, o) {
		return result, nil
	}
	return result, a.client.Status().Update(ctx, o)
}

// SetupConditions registers the controllers of Agent, SessionPool, AgentMcpServer and
// AgentHttpEgress.
func SetupConditions(mgr ctrl.Manager, operatorLabels map[string]string) error {
	c := mgr.GetClient()
	agents := accepted[*v1alpha1.Agent]{
		client: c, blank: func() *v1alpha1.Agent { return &v1alpha1.Agent{} },
		conditions: func(o *v1alpha1.Agent) *[]metav1.Condition { return &o.Status.Conditions },
		check: func(ctx context.Context, o *v1alpha1.Agent) error {
			if err := render.ValidateAgent(o.Spec, operatorLabels); err != nil {
				return err
			}
			return linked(ctx, c, o)
		},
	}
	mcps := accepted[*v1alpha1.AgentMcpServer]{
		client: c, blank: func() *v1alpha1.AgentMcpServer { return &v1alpha1.AgentMcpServer{} },
		conditions: func(o *v1alpha1.AgentMcpServer) *[]metav1.Condition { return &o.Status.Conditions },
		check: func(_ context.Context, o *v1alpha1.AgentMcpServer) error {
			_, err := render.ClusterHosts([]*v1alpha1.AgentMcpServer{o}, nil)
			return err
		},
	}
	egresses := accepted[*v1alpha1.AgentHttpEgress]{
		client: c, blank: func() *v1alpha1.AgentHttpEgress { return &v1alpha1.AgentHttpEgress{} },
		conditions: func(o *v1alpha1.AgentHttpEgress) *[]metav1.Condition { return &o.Status.Conditions },
		check: func(_ context.Context, o *v1alpha1.AgentHttpEgress) error {
			_, err := render.ClusterHosts(nil, []*v1alpha1.AgentHttpEgress{o})
			return err
		},
	}
	pools := accepted[*v1alpha1.SessionPool]{
		client: c, blank: func() *v1alpha1.SessionPool { return &v1alpha1.SessionPool{} },
		conditions: func(o *v1alpha1.SessionPool) *[]metav1.Condition { return &o.Status.Conditions },
		check:      poolCheck(c), requeue: time.Minute,
	}
	for _, kind := range []struct {
		object client.Object
		r      reconcile.Reconciler
	}{{&v1alpha1.AgentMcpServer{}, mcps}, {&v1alpha1.AgentHttpEgress{}, egresses}} {
		if err := ctrl.NewControllerManagedBy(mgr).For(kind.object).Complete(kind.r); err != nil {
			return err
		}
	}
	// What an Agent links is checked again as soon as it appears or goes.
	links := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		var list v1alpha1.AgentList
		if err := c.List(ctx, &list, client.InNamespace(o.GetNamespace())); err != nil {
			slog.Warn("listing agents failed", "namespace", o.GetNamespace(), "err", err)
		}
		var out []reconcile.Request
		for _, a := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: a.Namespace, Name: a.Name}})
		}
		return out
	})
	if err := ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.Agent{}).
		Watches(&v1alpha1.AgentMcpServer{}, links).Watches(&v1alpha1.AgentMcpServerToolOverride{}, links).
		Watches(&v1alpha1.AgentHttpEgress{}, links).Complete(agents); err != nil {
		return err
	}
	// What a pool refers to is checked again as soon as it changes.
	refs := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		var list v1alpha1.SessionPoolList
		if err := c.List(ctx, &list, client.InNamespace(o.GetNamespace())); err != nil {
			slog.Warn("listing pools failed", "namespace", o.GetNamespace(), "err", err)
		}
		var out []reconcile.Request
		for _, p := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
		}
		return out
	})
	return ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.SessionPool{}).
		Watches(&v1alpha1.Agent{}, refs).Watches(&v1alpha1.AgentMcpServer{}, refs).
		Watches(&v1alpha1.AgentMcpServerToolOverride{}, refs).Watches(&v1alpha1.AgentHttpEgress{}, refs).Complete(pools)
}

func poolCheck(c client.Client) func(context.Context, *v1alpha1.SessionPool) error {
	return func(ctx context.Context, p *v1alpha1.SessionPool) error {
		var agent v1alpha1.Agent
		if err := c.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: string(p.Spec.AgentRef)}, &agent); err != nil {
			return err
		}
		return linked(ctx, c, &agent)
	}
}

// linked reports the first object an Agent links that cannot be read.
func linked(ctx context.Context, c client.Client, a *v1alpha1.Agent) error {
	var err error
	check := func(name v1alpha1.ObjectName, o client.Object) {
		if err == nil {
			err = c.Get(ctx, types.NamespacedName{Namespace: a.Namespace, Name: string(name)}, o)
		}
	}
	for _, ref := range a.Spec.McpServerRefs {
		check(ref.Name, &v1alpha1.AgentMcpServer{})
	}
	for _, name := range a.Spec.McpToolOverrideRefs {
		check(name, &v1alpha1.AgentMcpServerToolOverride{})
	}
	for _, name := range a.Spec.EgressRefs {
		check(name, &v1alpha1.AgentHttpEgress{})
	}
	return err
}
