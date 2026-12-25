package controller

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/szymonrychu/any-agents-session-operator/internal/chat"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// +kubebuilder:rbac:groups=any-agents.io,resources=agents;agentauths;agentmcpservers;agentmcpservertooloverrides;agenthttpegresses;sessionpools;agentschats,verbs=get;list;watch
// +kubebuilder:rbac:groups=any-agents.io,resources=agents/status;agentauths/status;agentmcpservers/status;agenthttpegresses/status;sessionpools/status;agentschats/status,verbs=update

// accepted keeps the Accepted condition of one configuration kind.
type accepted[T client.Object] struct {
	client     client.Client
	blank      func() T
	conditions func(T) *[]metav1.Condition
	// check returns why the object cannot be used.
	check func(context.Context, T) error
	// note is the message of an accepted object; nil for none.
	note func(T) string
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
	} else if a.note != nil {
		condition.Message = a.note(o)
	}
	meta.SetStatusCondition(a.conditions(o), condition)
	result := ctrl.Result{RequeueAfter: a.requeue}
	if equality.Semantic.DeepEqual(before, o) {
		return result, nil
	}
	return result, a.client.Status().Update(ctx, o)
}

// SetupConditions registers the controllers of Agent, AgentAuth, SessionPool, AgentMcpServer,
// AgentHttpEgress and AgentsChat.
func SetupConditions(mgr ctrl.Manager, operatorLabels map[string]string, chatOn bool) error {
	c := mgr.GetClient()
	agents := accepted[*v1alpha1.Agent]{
		client: c, blank: func() *v1alpha1.Agent { return &v1alpha1.Agent{} },
		conditions: func(o *v1alpha1.Agent) *[]metav1.Condition { return &o.Status.Conditions },
		check: func(ctx context.Context, o *v1alpha1.Agent) error {
			o.Status.Login = nil
			if err := render.ValidateAgent(o.Spec, operatorLabels); err != nil {
				return err
			}
			var err error
			o.Status.Login, err = linked(ctx, c, o)
			return err
		},
		note: func(o *v1alpha1.Agent) string { return render.AgentNote(o.Spec) },
	}
	auths := accepted[*v1alpha1.AgentAuth]{
		client: c, blank: func() *v1alpha1.AgentAuth { return &v1alpha1.AgentAuth{} },
		conditions: func(o *v1alpha1.AgentAuth) *[]metav1.Condition { return &o.Status.Conditions },
		check: func(_ context.Context, o *v1alpha1.AgentAuth) error {
			return render.ValidateAuth(o)
		},
	}
	mcps := accepted[*v1alpha1.AgentMcpServer]{
		client: c, blank: func() *v1alpha1.AgentMcpServer { return &v1alpha1.AgentMcpServer{} },
		conditions: func(o *v1alpha1.AgentMcpServer) *[]metav1.Condition { return &o.Status.Conditions },
		check: func(_ context.Context, o *v1alpha1.AgentMcpServer) error {
			return render.ValidateMcpServer(o)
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
	rooms := accepted[*v1alpha1.AgentsChat]{
		client: c, blank: func() *v1alpha1.AgentsChat { return &v1alpha1.AgentsChat{} },
		conditions: func(o *v1alpha1.AgentsChat) *[]metav1.Condition { return &o.Status.Conditions },
		check: func(_ context.Context, o *v1alpha1.AgentsChat) error {
			if !chatOn {
				return errors.New(render.ChatOff)
			}
			_, err := chat.Compile(o.Spec)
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
	}{{&v1alpha1.AgentAuth{}, auths}, {&v1alpha1.AgentMcpServer{}, mcps}, {&v1alpha1.AgentHttpEgress{}, egresses},
		{&v1alpha1.AgentsChat{}, rooms}} {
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
		Watches(&v1alpha1.AgentHttpEgress{}, links).Watches(&v1alpha1.AgentAuth{}, links).Complete(agents); err != nil {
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
		Watches(&v1alpha1.AgentMcpServerToolOverride{}, refs).Watches(&v1alpha1.AgentHttpEgress{}, refs).
		Watches(&v1alpha1.AgentAuth{}, refs).Watches(&v1alpha1.AgentsChat{}, refs).Complete(pools)
}

func poolCheck(c client.Client) func(context.Context, *v1alpha1.SessionPool) error {
	return func(ctx context.Context, p *v1alpha1.SessionPool) error {
		missing, err := Missing(ctx, c, p.Namespace, v1alpha1.SessionSpec{AgentRef: p.Spec.AgentRef, ChatRefs: p.Spec.ChatRefs})
		if err != nil {
			return err
		}
		if missing != "" {
			return errors.New(missing)
		}
		var agent v1alpha1.Agent
		if err := c.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: string(p.Spec.AgentRef)}, &agent); err != nil {
			return err
		}
		if _, err = linked(ctx, c, &agent); err != nil {
			return err
		}
		var auth v1alpha1.AgentAuth
		if err := c.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: string(agent.Spec.AuthRef)}, &auth); err != nil {
			return err
		}
		if err := render.CheckVolumes(p.Spec.VolumeClaimTemplates, p.Spec.VolumeMounts, agent.Spec); err != nil {
			return err
		}
		return render.CheckUsageLimit(p.Spec.MaxUsageThreshold, &auth)
	}
}

// linked returns the login of an Agent, or why what it links cannot be used.
func linked(ctx context.Context, c client.Client, a *v1alpha1.Agent) (*v1alpha1.AgentLogin, error) {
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
	var egresses []*v1alpha1.AgentHttpEgress
	for _, name := range a.Spec.EgressRefs {
		e := &v1alpha1.AgentHttpEgress{}
		check(name, e)
		egresses = append(egresses, e)
	}
	if err != nil {
		return nil, err
	}
	auth := &v1alpha1.AgentAuth{}
	if err = c.Get(ctx, types.NamespacedName{Namespace: a.Namespace, Name: string(a.Spec.AuthRef)}, auth); err == nil {
		err = render.ValidateAuth(auth)
	}
	if err != nil {
		return nil, fmt.Errorf("authRef: %w", err)
	}
	return render.AgentLogin(a.Spec, auth, egresses)
}
