package agentcore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Telecominfraproject/olg-nats-agent-core/internal/registry"
	"github.com/Telecominfraproject/olg-nats-agent-core/internal/subjects"
	"github.com/nats-io/nats.go"
)

// WithQueueGroup sets the optional queue group used by a subscription registration.
func WithQueueGroup(queueGroup string) SubscriptionOption {
	return func(opts *SubscriptionOptions) {
		if opts == nil {
			return
		}
		opts.QueueGroup = queueGroup
	}
}

func (c *Client) registerConfigureHandler(target string, handler ConfigureHandler, opts ...SubscriptionOption) error {
	if handler == nil {
		return validationError("register_configure_handler", "configure handler is required")
	}
	subject, err := c.subjects.ConfigureSubject(target)
	if err != nil {
		return toPublicError(err)
	}
	subOpts, err := resolveSubscriptionOptions(opts...)
	if err != nil {
		return err
	}

	c.subMu.Lock()
	defer c.subMu.Unlock()

	snapshot, err := c.subscriptions.Add(registry.AddSpec{
		Kind:       registry.KindConfigure,
		Target:     target,
		Subject:    subject,
		QueueGroup: subOpts.QueueGroup,
		Callback:   c.bindConfigureCallback(handler),
	})
	if err != nil {
		return toPublicError(err)
	}
	c.syncSubscriptionHealth()

	c.logDebug("registered configure handler", "target", target, "subject", subject, "queue_group", subOpts.QueueGroup, "registration_id", snapshot.ID)
	if c.options.metrics != nil {
		c.options.metrics.IncSubscribe(string(registry.KindConfigure), subject, "registered")
	}

	if err := c.activateAfterRegistrationLocked(snapshot.ID, "register_configure_handler"); err != nil {
		c.rollbackRegistrationLocked(snapshot.ID, "register_configure_handler_rollback")
		return err
	}
	return nil
}

func (c *Client) registerActionHandler(target, action string, handler ActionHandler, opts ...SubscriptionOption) error {
	if handler == nil {
		return validationError("register_action_handler", "action handler is required")
	}
	subject, err := c.subjects.ActionSubject(target, action)
	if err != nil {
		return toPublicError(err)
	}
	subOpts, err := resolveSubscriptionOptions(opts...)
	if err != nil {
		return err
	}

	c.subMu.Lock()
	defer c.subMu.Unlock()

	snapshot, err := c.subscriptions.Add(registry.AddSpec{
		Kind:       registry.KindAction,
		Target:     target,
		Action:     action,
		Subject:    subject,
		QueueGroup: subOpts.QueueGroup,
		Callback:   c.bindActionCallback(handler),
	})
	if err != nil {
		return toPublicError(err)
	}
	c.syncSubscriptionHealth()

	c.logDebug("registered action handler", "target", target, "action", action, "subject", subject, "queue_group", subOpts.QueueGroup, "registration_id", snapshot.ID)
	if c.options.metrics != nil {
		c.options.metrics.IncSubscribe(string(registry.KindAction), subject, "registered")
	}

	if err := c.activateAfterRegistrationLocked(snapshot.ID, "register_action_handler"); err != nil {
		c.rollbackRegistrationLocked(snapshot.ID, "register_action_handler_rollback")
		return err
	}
	return nil
}

func (c *Client) registerResultHandler(target string, handler ResultHandler, opts ...SubscriptionOption) error {
	if handler == nil {
		return validationError("register_result_handler", "result handler is required")
	}
	subject, err := c.subjects.ResultSubject(target)
	if err != nil {
		return toPublicError(err)
	}
	subOpts, err := resolveSubscriptionOptions(opts...)
	if err != nil {
		return err
	}

	c.subMu.Lock()
	defer c.subMu.Unlock()

	snapshot, err := c.subscriptions.Add(registry.AddSpec{
		Kind:       registry.KindResult,
		Target:     target,
		Subject:    subject,
		QueueGroup: subOpts.QueueGroup,
		Callback:   c.bindResultCallback(handler),
	})
	if err != nil {
		return toPublicError(err)
	}
	c.syncSubscriptionHealth()

	c.logDebug("registered result handler", "target", target, "subject", subject, "queue_group", subOpts.QueueGroup, "registration_id", snapshot.ID)
	if c.options.metrics != nil {
		c.options.metrics.IncSubscribe(string(registry.KindResult), subject, "registered")
	}

	if err := c.activateAfterRegistrationLocked(snapshot.ID, "register_result_handler"); err != nil {
		c.rollbackRegistrationLocked(snapshot.ID, "register_result_handler_rollback")
		return err
	}
	return nil
}

func (c *Client) registerStatusHandler(target string, handler StatusHandler, opts ...SubscriptionOption) error {
	if handler == nil {
		return validationError("register_status_handler", "status handler is required")
	}
	subject, err := c.subjects.StatusSubject(target)
	if err != nil {
		return toPublicError(err)
	}
	subOpts, err := resolveSubscriptionOptions(opts...)
	if err != nil {
		return err
	}

	c.subMu.Lock()
	defer c.subMu.Unlock()

	snapshot, err := c.subscriptions.Add(registry.AddSpec{
		Kind:       registry.KindStatus,
		Target:     target,
		Subject:    subject,
		QueueGroup: subOpts.QueueGroup,
		Callback:   c.bindStatusCallback(handler),
	})
	if err != nil {
		return toPublicError(err)
	}
	c.syncSubscriptionHealth()

	c.logDebug("registered status handler", "target", target, "subject", subject, "queue_group", subOpts.QueueGroup, "registration_id", snapshot.ID)
	if c.options.metrics != nil {
		c.options.metrics.IncSubscribe(string(registry.KindStatus), subject, "registered")
	}

	if err := c.activateAfterRegistrationLocked(snapshot.ID, "register_status_handler"); err != nil {
		c.rollbackRegistrationLocked(snapshot.ID, "register_status_handler_rollback")
		return err
	}
	return nil
}

func (c *Client) registerStateHandler(target string, handler StateHandler, opts ...SubscriptionOption) error {
	if handler == nil {
		return validationError("register_state_handler", "state handler is required")
	}
	subject, err := c.subjects.StateSubject(target)
	if err != nil {
		return toPublicError(err)
	}
	subOpts, err := resolveSubscriptionOptions(opts...)
	if err != nil {
		return err
	}

	c.subMu.Lock()
	defer c.subMu.Unlock()

	snapshot, err := c.subscriptions.Add(registry.AddSpec{
		Kind:       registry.KindState,
		Target:     target,
		Subject:    subject,
		QueueGroup: subOpts.QueueGroup,
		Callback:   c.bindStateCallback(target, handler),
	})
	if err != nil {
		return toPublicError(err)
	}
	c.syncSubscriptionHealth()

	c.logDebug("registered state handler", "target", target, "subject", subject, "queue_group", subOpts.QueueGroup, "registration_id", snapshot.ID)
	if c.options.metrics != nil {
		c.options.metrics.IncSubscribe(string(registry.KindState), subject, "registered")
	}

	if err := c.activateAfterRegistrationLocked(snapshot.ID, "register_state_handler"); err != nil {
		c.rollbackRegistrationLocked(snapshot.ID, "register_state_handler_rollback")
		return err
	}
	return nil
}

func (c *Client) registerStateGetHandler(target string, handler StateGetHandler, opts ...SubscriptionOption) error {
	if handler == nil {
		return validationError("register_state_get_handler", "state get handler is required")
	}
	subject, err := c.subjects.StateGetSubject(target)
	if err != nil {
		return toPublicError(err)
	}
	subOpts, err := resolveSubscriptionOptions(opts...)
	if err != nil {
		return err
	}

	c.subMu.Lock()
	defer c.subMu.Unlock()

	snapshot, err := c.subscriptions.Add(registry.AddSpec{
		Kind:       registry.KindStateGet,
		Target:     target,
		Subject:    subject,
		QueueGroup: subOpts.QueueGroup,
		Callback:   c.bindStateGetCallback(target, handler),
	})
	if err != nil {
		return toPublicError(err)
	}
	c.syncSubscriptionHealth()

	c.logDebug("registered state get handler", "target", target, "subject", subject, "queue_group", subOpts.QueueGroup, "registration_id", snapshot.ID)
	if c.options.metrics != nil {
		c.options.metrics.IncSubscribe(string(registry.KindStateGet), subject, "registered")
	}

	if err := c.activateAfterRegistrationLocked(snapshot.ID, "register_state_get_handler"); err != nil {
		c.rollbackRegistrationLocked(snapshot.ID, "register_state_get_handler_rollback")
		return err
	}
	return nil
}

func (c *Client) activateAfterRegistrationLocked(id, op string) error {
	state := c.Health().State
	if state == StateNew || state == StateConnecting {
		return nil
	}

	if err := c.activateRegisteredSubscriptionByIDLocked(id, false, op); err != nil {
		return err
	}
	c.syncSubscriptionHealth()
	return nil
}

func (c *Client) activateAfterRegistration(id, op string) error {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	return c.activateAfterRegistrationLocked(id, op)
}

func (c *Client) activateAllRegisteredSubscriptions(op string) error {
	c.subMu.Lock()
	defer c.subMu.Unlock()

	records := c.subscriptions.ListActivations()
	var joined error
	for _, rec := range records {
		if err := c.activateRecordLocked(rec, false, op, true); err != nil {
			joined = errors.Join(joined, err)
		}
	}
	c.syncSubscriptionHealth()
	return joined
}

func (c *Client) restoreAllRegisteredSubscriptions() error {
	c.subMu.Lock()
	defer c.subMu.Unlock()

	records := c.subscriptions.RestoreRecords()
	if len(records) == 0 {
		return nil
	}

	type tempSub struct {
		rec registry.ActivationRecord
		sub *nats.Subscription
	}
	var createdSubs []tempSub
	var joined error

	for _, rec := range records {
		if rec.Active && rec.ActiveSub != nil {
			c.cleanupSubscription(rec.ActiveSub, "restore_subscriptions", rec.ID, rec.Subject, "failed to unsubscribe stale subscription before restore")
		}

		sub, err := c.createSubscriptionForRecord(rec, "restore_subscriptions", false)
		if err != nil {
			c.subscriptions.MarkInactive(rec.ID, err)
			joined = errors.Join(joined, err)
			c.logError("subscription restore failed to create NATS subscription", "registration_id", rec.ID, "subject", rec.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(rec.Kind), rec.Subject, "failure")
			}
			continue
		}

		createdSubs = append(createdSubs, tempSub{rec: rec, sub: sub})
	}

	if len(createdSubs) == 0 {
		c.syncSubscriptionHealth()
		return joined
	}

	nc, err := c.session.Connection()
	if err != nil {
		for _, ts := range createdSubs {
			_ = ts.sub.Unsubscribe()
			c.subscriptions.MarkInactive(ts.rec.ID, err)
		}
		joined = errors.Join(joined, toPublicError(err))
		c.syncSubscriptionHealth()
		return joined
	}

	flushTimeout := c.session.EffectiveConfig().Timeouts.SubscribeTimeout
	if err := nc.FlushTimeout(flushTimeout); err != nil {
		flushErr := &Error{
			Code:      CodeSubscribeFailed,
			Op:        "restore_subscriptions_batch_flush",
			Message:   "batch subscribe readiness flush failed",
			Retryable: true,
			Err:       err,
		}
		for _, ts := range createdSubs {
			_ = ts.sub.Unsubscribe()
			c.subscriptions.MarkInactive(ts.rec.ID, flushErr)
		}
		joined = errors.Join(joined, flushErr)
		c.syncSubscriptionHealth()
		return joined
	}

	for _, ts := range createdSubs {
		var staleSub *nats.Subscription
		_, exists := c.subscriptions.GetActivationRecord(ts.rec.ID)
		if exists {
			staleSub = c.subscriptions.MarkActive(ts.rec.ID, ts.sub)
		}
		if staleSub != nil {
			_ = staleSub.Unsubscribe()
		}
		if !exists {
			_ = ts.sub.Unsubscribe()
			continue
		}

		c.logInfo("subscription activated (batch)", "operation", "restore_subscriptions", "registration_id", ts.rec.ID, "subject", ts.rec.Subject, "kind", string(ts.rec.Kind), "queue_group", ts.rec.QueueGroup)
		if c.options.metrics != nil {
			c.options.metrics.IncSubscribe(string(ts.rec.Kind), ts.rec.Subject, "success")
		}
	}

	c.syncSubscriptionHealth()
	return joined
}

func (c *Client) activateRegisteredSubscriptionByIDLocked(id string, force bool, op string) error {
	rec, ok := c.activationRecordByIDLocked(id, force)
	if !ok {
		return nil
	}
	return c.activateRecordLocked(rec, force, op, true)
}

func (c *Client) activateRegisteredSubscriptionByID(id string, force bool, op string) error {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	return c.activateRegisteredSubscriptionByIDLocked(id, force, op)
}

func (c *Client) activationRecordByIDLocked(id string, force bool) (registry.ActivationRecord, bool) {
	rec, ok := c.subscriptions.GetActivationRecord(id)
	if !ok {
		return registry.ActivationRecord{}, false
	}
	if rec.Active && !force {
		return registry.ActivationRecord{}, false
	}
	return rec, true
}

func (c *Client) activationRecordByID(id string, force bool) (registry.ActivationRecord, bool) {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	return c.activationRecordByIDLocked(id, force)
}

func (c *Client) activateRecordLocked(rec registry.ActivationRecord, force bool, op string, flush bool) error {
	if rec.Active && !force {
		return nil
	}

	if force && rec.ActiveSub != nil {
		c.cleanupSubscription(rec.ActiveSub, op, rec.ID, rec.Subject, "failed to unsubscribe stale subscription before restore")
	}

	sub, err := c.createSubscriptionForRecord(rec, op, flush)
	if err != nil {
		c.subscriptions.MarkInactive(rec.ID, err)

		c.logError("subscription activation failed", "operation", op, "registration_id", rec.ID, "subject", rec.Subject, "kind", string(rec.Kind), "error", err)
		if c.options.metrics != nil {
			c.options.metrics.IncSubscribe(string(rec.Kind), rec.Subject, "failure")
		}
		return err
	}

	var staleSub *nats.Subscription
	_, exists := c.subscriptions.GetActivationRecord(rec.ID)
	if exists {
		staleSub = c.subscriptions.MarkActive(rec.ID, sub)
	}
	if staleSub != nil {
		if err := staleSub.Unsubscribe(); err != nil {
			c.logWarn("failed to unsubscribe stale subscription after override", "operation", op, "registration_id", rec.ID, "subject", rec.Subject, "error", err)
			if c.options.errorSink != nil {
				c.options.errorSink(err)
			}
		}
	}
	if !exists {
		c.cleanupSubscription(sub, op, rec.ID, rec.Subject, "failed to cleanup active subscription after registration was removed during activation")
		return nil
	}

	c.logInfo("subscription activated", "operation", op, "registration_id", rec.ID, "subject", rec.Subject, "kind", string(rec.Kind), "queue_group", rec.QueueGroup)
	if c.options.metrics != nil {
		c.options.metrics.IncSubscribe(string(rec.Kind), rec.Subject, "success")
	}
	return nil
}

func (c *Client) activateRecord(rec registry.ActivationRecord, force bool, op string) error {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	return c.activateRecordLocked(rec, force, op, true)
}

func (c *Client) createSubscriptionForRecord(rec registry.ActivationRecord, op string, flush bool) (*nats.Subscription, error) {
	switch rec.Kind {
	case registry.KindConfigure:
		return c.subscribeConfigure(rec.Subject, rec.QueueGroup, rec.Callback, flush)
	case registry.KindAction:
		return c.subscribeAction(rec.Subject, rec.QueueGroup, rec.Callback, flush)
	case registry.KindResult:
		return c.subscribeResult(rec.Subject, rec.QueueGroup, rec.Callback, flush)
	case registry.KindStatus:
		return c.subscribeStatus(rec.Subject, rec.QueueGroup, rec.Callback, flush)
	case registry.KindState:
		return c.subscribeState(rec.Subject, rec.QueueGroup, rec.Callback, flush)
	case registry.KindStateGet:
		return c.subscribeStateGet(rec.Subject, rec.QueueGroup, rec.Callback, flush)
	default:
		return nil, &Error{
			Code:      CodeValidation,
			Op:        op,
			Subject:   rec.Subject,
			Message:   "unsupported subscription kind",
			Retryable: false,
		}
	}
}

func (c *Client) cleanupSubscription(sub *nats.Subscription, op, registrationID, subject, message string) {
	if sub == nil {
		return
	}
	if err := sub.Unsubscribe(); err != nil {
		c.logWarn(message, "operation", op, "registration_id", registrationID, "subject", subject, "error", err)
		if c.options.errorSink != nil {
			c.options.errorSink(err)
		}
	}
}

func (c *Client) deactivateAllSubscriptions(op string) error {
	c.subMu.Lock()
	handles := c.subscriptions.ClearActiveHandles()
	c.subMu.Unlock()

	var joined error
	for _, handle := range handles {
		if handle.Sub == nil {
			continue
		}
		if err := handle.Sub.Unsubscribe(); err != nil {
			joined = errors.Join(joined, &Error{
				Code:      CodeShutdown,
				Op:        op,
				Subject:   handle.Subject,
				Message:   "failed to unsubscribe active handler",
				Retryable: true,
				Err:       err,
			})
		}
	}
	c.syncSubscriptionHealth()
	return joined
}

func (c *Client) rollbackRegistrationLocked(id, op string) {
	handle, removed := c.subscriptions.Remove(id)
	if !removed {
		c.syncSubscriptionHealth()
		return
	}

	if handle.Sub != nil {
		if err := handle.Sub.Unsubscribe(); err != nil {
			c.logWarn("failed to cleanup active subscription during registration rollback", "operation", op, "registration_id", handle.ID, "subject", handle.Subject, "error", err)
			if c.options.errorSink != nil {
				c.options.errorSink(err)
			}
		}
	}

	c.syncSubscriptionHealth()
}

func (c *Client) rollbackRegistration(id, op string) {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	c.rollbackRegistrationLocked(id, op)
}

func (c *Client) onSessionReconnected() {
	if !c.callbacksEnabled.Load() {
		return
	}
	c.logInfo("restoring subscriptions after reconnect")
	if err := c.restoreAllRegisteredSubscriptions(); err != nil {
		c.logError("subscription restore failed", "error", err)
		if c.options.errorSink != nil {
			c.options.errorSink(err)
		}
		return
	}
	c.logInfo("subscription restore completed")
	c.logInfo("restoring active KV watches after reconnect")
	if err := c.restoreAllActiveWatches(); err != nil {
		c.logError("KV watches restore failed", "error", err)
		if c.options.errorSink != nil {
			c.options.errorSink(err)
		}
		return
	}
	c.logInfo("KV watches restore completed")

	if c.options.reconnectHandler != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					err := fmt.Errorf("reconnect handler panicked: %v", r)
					c.logError("reconnect handler panicked", "error", err)
					if c.options.errorSink != nil {
						c.options.errorSink(err)
					}
				}
			}()
			c.options.reconnectHandler()
		}()
	}
}

func (c *Client) onSessionDisconnected() {
	if !c.callbacksEnabled.Load() {
		return
	}
	c.logWarn("session disconnected")

	if c.options.disconnectHandler != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					err := fmt.Errorf("disconnect handler panicked: %v", r)
					c.logError("disconnect handler panicked", "error", err)
					if c.options.errorSink != nil {
						c.options.errorSink(err)
					}
				}
			}()
			c.options.disconnectHandler()
		}()
	}
}

func (c *Client) onSessionClosed() {
	c.callbacksEnabled.Store(false)
	c.cancelHandlerContext()

	if err := c.deactivateAllSubscriptions("session_closed"); err != nil {
		c.logWarn("failed to clear active subscriptions after session closed", "error", err)
		if c.options.errorSink != nil {
			c.options.errorSink(err)
		}
	}
}

func (c *Client) syncSubscriptionHealth() {
	if c.subscriptions == nil || c.session == nil {
		return
	}
	registered, active := c.subscriptions.Counts()
	c.session.SetSubscriptionCounts(registered, active)
}

func (c *Client) subscribeConfigure(subject, queueGroup string, callback nats.MsgHandler, flush bool) (*nats.Subscription, error) {
	return c.subscribeInternal("subscribe_configure", string(registry.KindConfigure), subject, queueGroup, callback, flush)
}

func (c *Client) subscribeAction(subject, queueGroup string, callback nats.MsgHandler, flush bool) (*nats.Subscription, error) {
	return c.subscribeInternal("subscribe_action", string(registry.KindAction), subject, queueGroup, callback, flush)
}

func (c *Client) subscribeResult(subject, queueGroup string, callback nats.MsgHandler, flush bool) (*nats.Subscription, error) {
	return c.subscribeInternal("subscribe_result", string(registry.KindResult), subject, queueGroup, callback, flush)
}

func (c *Client) subscribeStatus(subject, queueGroup string, callback nats.MsgHandler, flush bool) (*nats.Subscription, error) {
	return c.subscribeInternal("subscribe_status", string(registry.KindStatus), subject, queueGroup, callback, flush)
}

func (c *Client) subscribeState(subject, queueGroup string, callback nats.MsgHandler, flush bool) (*nats.Subscription, error) {
	return c.subscribeInternal("subscribe_state", string(registry.KindState), subject, queueGroup, callback, flush)
}

func (c *Client) subscribeStateGet(subject, queueGroup string, callback nats.MsgHandler, flush bool) (*nats.Subscription, error) {
	return c.subscribeInternal("subscribe_state_get", string(registry.KindStateGet), subject, queueGroup, callback, flush)
}

func (c *Client) subscribeInternal(op, kind, subject, queueGroup string, callback nats.MsgHandler, flush bool) (*nats.Subscription, error) {
	if callback == nil {
		return nil, validationError(op, "subscription callback is required")
	}
	if strings.TrimSpace(subject) == "" {
		return nil, validationError(op, "subscription subject is required")
	}

	nc, err := c.session.Connection()
	if err != nil {
		return nil, toPublicError(err)
	}

	var sub *nats.Subscription
	if strings.TrimSpace(queueGroup) != "" {
		sub, err = nc.QueueSubscribe(subject, queueGroup, callback)
	} else {
		sub, err = nc.Subscribe(subject, callback)
	}
	if err != nil {
		return nil, &Error{
			Code:      CodeSubscribeFailed,
			Op:        op,
			Subject:   subject,
			Message:   "subscribe operation failed",
			Retryable: true,
			Err:       err,
		}
	}

	if flush {
		if err := nc.FlushTimeout(c.session.EffectiveConfig().Timeouts.SubscribeTimeout); err != nil {
			_ = sub.Unsubscribe()
			return nil, &Error{
				Code:      CodeSubscribeFailed,
				Op:        op,
				Subject:   subject,
				Message:   "subscribe readiness flush failed",
				Retryable: true,
				Err:       err,
			}
		}
	}

	c.logDebug("subscription created", "kind", kind, "subject", subject, "queue_group", queueGroup)
	return sub, nil
}

func (c *Client) bindConfigureCallback(handler ConfigureHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		if !c.callbacksEnabled.Load() {
			return
		}
		if msg == nil {
			c.logWarn("dropping nil configure message")
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindConfigure), "", "decode_failed")
			}
			return
		}
		started := time.Now()
		payload, err := decodeConfigureNotification("decode_configure_notification", msg.Data)
		if err != nil {
			c.logWarn("dropping configure message after decode/validate failure", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindConfigure), msg.Subject, "decode_failed")
			}
			return
		}
		if err := c.callConfigureHandler(handler, payload); err != nil {
			c.logError("configure handler returned error", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindConfigure), msg.Subject, "handler_failed")
			}
			return
		}
		if c.options.metrics != nil {
			c.options.metrics.ObserveHandlerLatency(string(registry.KindConfigure), msg.Subject, time.Since(started))
		}
	}
}

func (c *Client) bindActionCallback(handler ActionHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		if !c.callbacksEnabled.Load() {
			return
		}
		if msg == nil {
			c.logWarn("dropping nil action message")
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindAction), "", "decode_failed")
			}
			return
		}
		started := time.Now()
		payload, err := decodeActionCommand("decode_action_command", msg.Data)
		if err != nil {
			c.logWarn("dropping action message after decode/validate failure", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindAction), msg.Subject, "decode_failed")
			}
			return
		}
		if err := c.callActionHandler(handler, payload); err != nil {
			c.logError("action handler returned error", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindAction), msg.Subject, "handler_failed")
			}
			return
		}
		if c.options.metrics != nil {
			c.options.metrics.ObserveHandlerLatency(string(registry.KindAction), msg.Subject, time.Since(started))
		}
	}
}

func (c *Client) bindResultCallback(handler ResultHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		if !c.callbacksEnabled.Load() {
			return
		}
		if msg == nil {
			c.logWarn("dropping nil result message")
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindResult), "", "decode_failed")
			}
			return
		}
		started := time.Now()
		payload, err := decodeResultEnvelope("decode_result_envelope", msg.Data)
		if err != nil {
			c.logWarn("dropping result message after decode/validate failure", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindResult), msg.Subject, "decode_failed")
			}
			return
		}
		if err := c.callResultHandler(handler, payload); err != nil {
			c.logError("result handler returned error", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindResult), msg.Subject, "handler_failed")
			}
			return
		}
		if c.options.metrics != nil {
			c.options.metrics.ObserveHandlerLatency(string(registry.KindResult), msg.Subject, time.Since(started))
		}
	}
}

func (c *Client) bindStatusCallback(handler StatusHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		if !c.callbacksEnabled.Load() {
			return
		}
		if msg == nil {
			c.logWarn("dropping nil status message")
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindStatus), "", "decode_failed")
			}
			return
		}
		started := time.Now()
		payload, err := decodeStatusEnvelope("decode_status_envelope", msg.Data)
		if err != nil {
			c.logWarn("dropping status message after decode/validate failure", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindStatus), msg.Subject, "decode_failed")
			}
			return
		}
		if err := c.callStatusHandler(handler, payload); err != nil {
			c.logError("status handler returned error", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindStatus), msg.Subject, "handler_failed")
			}
			return
		}
		if c.options.metrics != nil {
			c.options.metrics.ObserveHandlerLatency(string(registry.KindStatus), msg.Subject, time.Since(started))
		}
	}
}

func (c *Client) bindStateCallback(target string, handler StateHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		if !c.callbacksEnabled.Load() {
			return
		}
		if msg == nil {
			c.logWarn("dropping nil state message")
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindState), "", "decode_failed")
			}
			return
		}
		started := time.Now()
		payload, err := decodeStateEnvelopeWithLimit("decode_state_envelope", msg.Data, c.stateWireLimitValue(), c.stateInnerPayloadLimit())
		if err != nil {
			c.logWarn("dropping state message after decode/validate failure", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindState), msg.Subject, "decode_failed")
			}
			return
		}
		if payload.Target != target {
			c.logWarn("dropping state message with mismatched target", "subject", msg.Subject, "expected_target", target, "actual_target", payload.Target)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindState), msg.Subject, "target_mismatch")
			}
			return
		}
		if err := c.callStateHandler(handler, payload); err != nil {
			c.logError("state handler returned error", "subject", msg.Subject, "error", err)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindState), msg.Subject, "handler_failed")
			}
			return
		}
		if c.options.metrics != nil {
			c.options.metrics.ObserveHandlerLatency(string(registry.KindState), msg.Subject, time.Since(started))
		}
	}
}

func (c *Client) bindStateGetCallback(target string, handler StateGetHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		if !c.callbacksEnabled.Load() {
			return
		}
		if msg == nil {
			c.logWarn("dropping nil state get message")
			return
		}
		if msg.Reply == "" {
			c.logWarn("dropping state get message without reply subject", "subject", msg.Subject)
			return
		}

		select {
		case c.stateGetSem <- struct{}{}:
			// worker slot acquired
		default:
			c.logWarn("state get worker pool saturated, replying service_busy", "target", target, "subject", msg.Subject)
			if c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindStateGet), msg.Subject, "service_busy")
			}
			reply := StateGetReply{
				Version: "1.0",
				Target:  target,
				Error: &StateGetWireError{
					Code:    CodeServiceBusy,
					Message: "All state collection workers are occupied",
				},
			}
			if data, err := json.Marshal(reply); err == nil {
				if nc, err := c.session.Connection(); err == nil {
					_ = nc.Publish(msg.Reply, data)
				}
			}
			return
		}

		go func() {
			defer func() {
				<-c.stateGetSem
			}()

			started := time.Now()
			timeout := c.stateGetTimeout
			if timeout <= 0 {
				timeout = 3 * time.Second
			}
			ctx, cancel := context.WithTimeout(c.handlerContext(), timeout)
			defer cancel()

			type handlerResult struct {
				env StateEnvelope
				err error
			}
			done := make(chan handlerResult, 1)

			go func() {
				var env StateEnvelope
				var handlerErr error
				defer func() {
					if recovered := recover(); recovered != nil {
						handlerErr = fmt.Errorf("state get handler panicked: %v", recovered)
						c.logError("state get handler panicked", "target", target, "error", handlerErr)
						if c.options.metrics != nil {
							c.options.metrics.IncSubscribe(string(registry.KindStateGet), msg.Subject, "handler_panic")
						}
					}
					done <- handlerResult{env: env, err: handlerErr}
				}()
				env, handlerErr = handler(ctx)
			}()

			var res handlerResult
			timedOut := false
			select {
			case res = <-done:
			case <-ctx.Done():
				// Retain the worker slot until the underlying handler terminates
				// so blocked handlers cannot cause unbounded goroutine creation.
				defer func() {
					<-done
				}()
				if ctx.Err() == context.DeadlineExceeded {
					timedOut = true
				} else {
					res.err = ctx.Err()
				}
			}

			env := res.env
			handlerErr := res.err

			var reply StateGetReply
			if timedOut || ctx.Err() == context.DeadlineExceeded {
				c.logWarn("state collection timed out", "target", target, "subject", msg.Subject)
				reply = StateGetReply{
					Version: "1.0",
					Target:  target,
					Error: &StateGetWireError{
						Code:    CodeCollectionTimeout,
						Message: "state collection exceeded 3s execution deadline",
					},
				}
				if c.options.metrics != nil {
					c.options.metrics.IncSubscribe(string(registry.KindStateGet), msg.Subject, "timeout")
				}
			} else if handlerErr != nil {
				c.logError("state collection failed", "target", target, "subject", msg.Subject, "error", handlerErr)
				reply = StateGetReply{
					Version: "1.0",
					Target:  target,
					Error: &StateGetWireError{
						Code:    CodeCollectionFailed,
						Message: handlerErr.Error(),
					},
				}
				if c.options.metrics != nil {
					c.options.metrics.IncSubscribe(string(registry.KindStateGet), msg.Subject, "handler_failed")
				}
			} else {
				if env.Version == "" {
					env.Version = "1.0"
				}
				if env.Target == "" {
					env.Target = target
				}
				if env.Timestamp.IsZero() {
					env.Timestamp = c.options.now().UTC()
				}
				if valErr := validateStateEnvelopeWithLimit("state_get", env, c.stateInnerPayloadLimit()); valErr != nil || env.Target != target {
					if valErr == nil {
						valErr = validationError("state_get", fmt.Sprintf("target %q does not match expected %q", env.Target, target))
					}
					c.logError("state collection returned invalid envelope", "target", target, "subject", msg.Subject, "error", valErr)
					reply = StateGetReply{
						Version: "1.0",
						Target:  target,
						Error: &StateGetWireError{
							Code:    CodeCollectionFailed,
							Message: valErr.Error(),
						},
					}
					if c.options.metrics != nil {
						c.options.metrics.IncSubscribe(string(registry.KindStateGet), msg.Subject, "handler_failed")
					}
				} else {
					reply = StateGetReply{
						Version: "1.0",
						Target:  target,
						State:   &env,
					}
				}
			}

			var nc *nats.Conn
			if c.session != nil {
				nc, _ = c.session.Connection()
			}
			limit := c.effectiveStateWireLimit(nc)
			wasStateReply := reply.State != nil
			data, fellBack, err := marshalBoundedStateGetReply(target, reply, limit)
			if err != nil {
				c.logError("failed to encode bounded state get reply", "target", target, "subject", msg.Subject, "limit_bytes", limit, "error", err)
				return
			}
			if fellBack {
				c.logError("state get reply exceeded wire limit; sent bounded error fallback", "target", target, "subject", msg.Subject, "size_bytes", len(data), "limit_bytes", limit)
				if wasStateReply && c.options.metrics != nil {
					c.options.metrics.IncSubscribe(string(registry.KindStateGet), msg.Subject, "handler_failed")
				}
			} else if wasStateReply && c.options.metrics != nil {
				c.options.metrics.IncSubscribe(string(registry.KindStateGet), msg.Subject, "success")
				c.options.metrics.ObserveHandlerLatency(string(registry.KindStateGet), msg.Subject, time.Since(started))
			}

			if c.publishStateReply != nil {
				c.publishStateReply(msg.Reply, data)
				return
			}
			if nc == nil {
				var connErr error
				nc, connErr = c.session.Connection()
				if connErr != nil {
					c.logError("failed to get connection to publish state get reply", "target", target, "error", connErr)
					return
				}
			}
			if err := nc.Publish(msg.Reply, data); err != nil {
				c.logWarn("failed to publish state get reply", "target", target, "reply_subject", msg.Reply, "error", err)
			}
		}()
	}
}

func (c *Client) callConfigureHandler(handler ConfigureHandler, msg ConfigureNotification) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &Error{
				Code:      CodeSubscribeFailed,
				Op:        "dispatch_configure_handler",
				Message:   "configure handler panicked",
				Retryable: false,
				Err:       fmt.Errorf("panic: %v", recovered),
			}
		}
	}()
	return handler(c.handlerContext(), msg)
}

func (c *Client) callActionHandler(handler ActionHandler, msg ActionCommand) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &Error{
				Code:      CodeSubscribeFailed,
				Op:        "dispatch_action_handler",
				Message:   "action handler panicked",
				Retryable: false,
				Err:       fmt.Errorf("panic: %v", recovered),
			}
		}
	}()
	return handler(c.handlerContext(), msg)
}

func (c *Client) callResultHandler(handler ResultHandler, msg ResultEnvelope) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &Error{
				Code:      CodeSubscribeFailed,
				Op:        "dispatch_result_handler",
				Message:   "result handler panicked",
				Retryable: false,
				Err:       fmt.Errorf("panic: %v", recovered),
			}
		}
	}()
	return handler(c.handlerContext(), msg)
}

func (c *Client) callStatusHandler(handler StatusHandler, msg StatusEnvelope) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &Error{
				Code:      CodeSubscribeFailed,
				Op:        "dispatch_status_handler",
				Message:   "status handler panicked",
				Retryable: false,
				Err:       fmt.Errorf("panic: %v", recovered),
			}
		}
	}()
	return handler(c.handlerContext(), msg)
}

func (c *Client) callStateHandler(handler StateHandler, msg StateEnvelope) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &Error{
				Code:      CodeSubscribeFailed,
				Op:        "dispatch_state_handler",
				Message:   "state handler panicked",
				Retryable: false,
				Err:       fmt.Errorf("panic: %v", recovered),
			}
		}
	}()
	return handler(c.handlerContext(), msg)
}

func decodeConfigureNotification(op string, data []byte) (ConfigureNotification, error) {
	var msg ConfigureNotification
	if err := decodePayload(op, data, &msg); err != nil {
		return ConfigureNotification{}, err
	}
	if err := validateConfigureNotification(op, msg); err != nil {
		return ConfigureNotification{}, err
	}
	return msg, nil
}

func decodeActionCommand(op string, data []byte) (ActionCommand, error) {
	var msg ActionCommand
	if err := decodePayload(op, data, &msg); err != nil {
		return ActionCommand{}, err
	}
	if err := validateActionCommand(op, msg); err != nil {
		return ActionCommand{}, err
	}
	return msg, nil
}

func decodeResultEnvelope(op string, data []byte) (ResultEnvelope, error) {
	var msg ResultEnvelope
	if err := decodePayload(op, data, &msg); err != nil {
		return ResultEnvelope{}, err
	}
	if err := validateResultEnvelope(op, msg); err != nil {
		return ResultEnvelope{}, err
	}
	return msg, nil
}

func decodeStatusEnvelope(op string, data []byte) (StatusEnvelope, error) {
	var msg StatusEnvelope
	if err := decodePayload(op, data, &msg); err != nil {
		return StatusEnvelope{}, err
	}
	if err := validateStatusEnvelope(op, msg); err != nil {
		return StatusEnvelope{}, err
	}
	return msg, nil
}

func decodeStateEnvelope(op string, data []byte) (StateEnvelope, error) {
	return decodeStateEnvelopeWithLimit(op, data, maxStateWireSize, maxStatePayloadSize)
}

func decodeStateEnvelopeWithLimit(op string, data []byte, maxWire, maxInner int) (StateEnvelope, error) {
	if len(data) > maxWire {
		return StateEnvelope{}, validationError(op, fmt.Sprintf("state envelope exceeds %d-byte wire limit", maxWire))
	}
	var msg StateEnvelope
	if err := decodePayload(op, data, &msg); err != nil {
		return StateEnvelope{}, err
	}
	if err := validateStateEnvelopeWithLimit(op, msg, maxInner); err != nil {
		return StateEnvelope{}, err
	}
	return msg, nil
}

const maxStateErrorMessageBytes = 1024

func truncateErrorMessage(msg string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(msg) <= maxBytes {
		return msg
	}
	const suffix = "..."
	if maxBytes <= len(suffix) {
		return msg[:maxBytes]
	}
	return msg[:maxBytes-len(suffix)] + suffix
}

func marshalBoundedStateGetReply(target string, reply StateGetReply, limit int) ([]byte, bool, error) {
	if reply.Error != nil {
		reply.Error.Message = truncateErrorMessage(reply.Error.Message, maxStateErrorMessageBytes)
	}
	data, err := json.Marshal(reply)
	if err != nil {
		return nil, false, err
	}
	if limit <= 0 || len(data) <= limit {
		return data, false, nil
	}

	fallbackMsg := fmt.Sprintf("serialized state reply (%d bytes) exceeds %d-byte wire limit", len(data), limit)
	if reply.State == nil {
		fallbackMsg = fmt.Sprintf("serialized error reply (%d bytes) exceeds %d-byte wire limit", len(data), limit)
	}
	fallback := StateGetReply{
		Version: "1.0",
		Target:  target,
		Error: &StateGetWireError{
			Code:    CodeCollectionFailed,
			Message: truncateErrorMessage(fallbackMsg, maxStateErrorMessageBytes),
		},
	}
	fbData, err := json.Marshal(fallback)
	if err != nil {
		return nil, true, err
	}
	if len(fbData) > limit {
		fallback.Error.Message = "reply exceeds wire limit"
		fbData, err = json.Marshal(fallback)
		if err != nil {
			return nil, true, err
		}
		if len(fbData) > limit {
			return nil, true, fmt.Errorf("fallback state reply (%d bytes) exceeds wire limit (%d bytes)", len(fbData), limit)
		}
	}
	return fbData, true, nil
}

func decodeStateGetReply(data []byte) (StateEnvelope, error) {
	return decodeStateGetReplyWithLimit(data, "", maxStateWireSize, maxStatePayloadSize)
}

func decodeStateGetReplyWithLimit(data []byte, expectedTarget string, maxWire, maxInner int) (StateEnvelope, error) {
	if len(data) == 0 || len(data) > maxWire {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	var reply StateGetReply
	if err := json.Unmarshal(data, &reply); err != nil {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	if reply.Version != "1.0" || subjects.ValidateTarget(reply.Target) != nil {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	if expectedTarget != "" && reply.Target != expectedTarget {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	if (reply.State == nil && reply.Error == nil) || (reply.State != nil && reply.Error != nil) {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	if reply.Error != nil {
		if strings.TrimSpace(reply.Error.Code) == "" {
			return StateEnvelope{}, ErrMalformedStateGetReply
		}
		return StateEnvelope{}, &StateGetError{
			Code:    reply.Error.Code,
			Message: reply.Error.Message,
		}
	}
	if reply.State == nil {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	env := *reply.State
	if err := validateStateEnvelopeWithLimit("decode_state_get_reply", env, maxInner); err != nil {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	if env.Target != reply.Target {
		return StateEnvelope{}, ErrMalformedStateGetReply
	}
	return env, nil
}

func decodePayload(op string, data []byte, out any) error {
	if len(data) == 0 {
		return &Error{
			Code:      CodeValidation,
			Op:        op,
			Message:   "payload is required",
			Retryable: false,
		}
	}
	if err := json.Unmarshal(data, out); err != nil {
		return &Error{
			Code:      CodeDecodeFailed,
			Op:        op,
			Message:   "failed to decode payload",
			Retryable: false,
			Err:       err,
		}
	}
	return nil
}

func validateConfigureNotification(op string, msg ConfigureNotification) error {
	if err := requiredString(op, "version", msg.Version); err != nil {
		return err
	}
	if err := requiredString(op, "rpc_id", msg.RPCID); err != nil {
		return err
	}
	if err := requiredString(op, "target", msg.Target); err != nil {
		return err
	}
	if err := requiredString(op, "command_type", msg.CommandType); err != nil {
		return err
	}
	if err := requiredString(op, "uuid", msg.UUID); err != nil {
		return err
	}
	if err := requiredString(op, "kv_bucket", msg.KVBucket); err != nil {
		return err
	}
	if err := requiredString(op, "kv_key", msg.KVKey); err != nil {
		return err
	}
	return requiredTimestamp(op, "timestamp", msg.Timestamp)
}

func validateActionCommand(op string, msg ActionCommand) error {
	if err := requiredString(op, "version", msg.Version); err != nil {
		return err
	}
	if err := requiredString(op, "rpc_id", msg.RPCID); err != nil {
		return err
	}
	if err := requiredString(op, "target", msg.Target); err != nil {
		return err
	}
	if err := requiredString(op, "command_type", msg.CommandType); err != nil {
		return err
	}
	if err := requiredString(op, "action", msg.Action); err != nil {
		return err
	}
	if err := requiredTimestamp(op, "timestamp", msg.Timestamp); err != nil {
		return err
	}
	return requiredJSON(op, "payload", msg.Payload)
}

func validateResultEnvelope(op string, msg ResultEnvelope) error {
	if err := requiredString(op, "version", msg.Version); err != nil {
		return err
	}
	if err := requiredString(op, "rpc_id", msg.RPCID); err != nil {
		return err
	}
	if err := requiredString(op, "target", msg.Target); err != nil {
		return err
	}
	if err := requiredString(op, "result", msg.Result); err != nil {
		return err
	}
	if err := requiredTimestamp(op, "timestamp", msg.Timestamp); err != nil {
		return err
	}
	if err := optionalString(op, "command_type", msg.CommandType); err != nil {
		return err
	}
	if err := optionalString(op, "uuid", msg.UUID); err != nil {
		return err
	}
	if err := optionalString(op, "action", msg.Action); err != nil {
		return err
	}
	if err := optionalString(op, "error_code", msg.ErrorCode); err != nil {
		return err
	}

	if msg.CommandType != "" {
		if msg.CommandType != "configure" && msg.CommandType != "action" {
			return validationError(op, "command_type must be either 'configure' or 'action'")
		}
		if msg.CommandType == "configure" {
			if strings.TrimSpace(msg.UUID) == "" {
				return validationError(op, "uuid is required for configure results")
			}
		}
		if msg.CommandType == "action" {
			if strings.TrimSpace(msg.Action) == "" {
				return validationError(op, "action is required for action results")
			}
		}
	}

	return optionalJSON(op, "payload", msg.Payload)
}

func validateStatusEnvelope(op string, msg StatusEnvelope) error {
	if err := requiredString(op, "version", msg.Version); err != nil {
		return err
	}
	if err := requiredString(op, "target", msg.Target); err != nil {
		return err
	}
	if err := requiredString(op, "status", msg.Status); err != nil {
		return err
	}
	if err := requiredTimestamp(op, "timestamp", msg.Timestamp); err != nil {
		return err
	}
	if err := optionalString(op, "rpc_id", msg.RPCID); err != nil {
		return err
	}
	if err := optionalString(op, "uuid", msg.UUID); err != nil {
		return err
	}
	if err := optionalString(op, "stage", msg.Stage); err != nil {
		return err
	}
	return optionalJSON(op, "payload", msg.Payload)
}

// State size contract:
//   - maxStateWireSize (1 MiB) limits the complete serialized NATS message
//     (StateEnvelope on state.<target> and StateGetReply on state.get.<target> replies).
//   - maxStatePayloadSize (1 MiB - 4 KiB) limits the inner StateEnvelope.Payload JSON,
//     reserving 4 KiB for envelope and reply wrapper overhead so valid payloads fit
//     within maxStateWireSize and NATS's default 1 MiB max_payload.
const (
	stateWrapperOverhead = 4096
	maxStateWireSize     = 1024 * 1024 // 1 MiB minimum & default
	maxStatePayloadSize  = maxStateWireSize - stateWrapperOverhead
)

func validateStateEnvelope(op string, msg StateEnvelope) error {
	return validateStateEnvelopeWithLimit(op, msg, maxStatePayloadSize)
}

func validateStateEnvelopeWithLimit(op string, msg StateEnvelope, maxInner int) error {
	if err := requiredString(op, "version", msg.Version); err != nil {
		return err
	}
	if msg.Version != "1.0" {
		return validationError(op, "version must be 1.0")
	}
	if err := requiredString(op, "target", msg.Target); err != nil {
		return err
	}
	if err := subjects.ValidateTarget(msg.Target); err != nil {
		return validationError(op, err.Error())
	}
	if err := optionalString(op, "uuid", msg.UUID); err != nil {
		return err
	}
	if err := requiredTimestamp(op, "timestamp", msg.Timestamp); err != nil {
		return err
	}
	if len(msg.Payload) == 0 {
		return validationError(op, "payload is required")
	}
	if len(msg.Payload) > maxInner {
		return validationError(op, fmt.Sprintf("payload exceeds %d-byte limit", maxInner))
	}
	return requiredJSON(op, "payload", msg.Payload)
}

func resolveSubscriptionOptions(opts ...SubscriptionOption) (SubscriptionOptions, error) {
	var out SubscriptionOptions
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt(&out)
	}
	if strings.ContainsAny(out.QueueGroup, " \t\r\n") {
		return SubscriptionOptions{}, validationError("register_handler_options", "queue group cannot contain whitespace")
	}
	return out, nil
}

func requiredString(op, field, value string) error {
	if strings.TrimSpace(value) == "" {
		return validationError(op, field+" is required")
	}
	return nil
}

func optionalString(op, field, value string) error {
	if value == "" {
		return nil
	}
	if strings.TrimSpace(value) == "" {
		return validationError(op, field+" cannot be whitespace")
	}
	return nil
}

func requiredTimestamp(op, field string, value time.Time) error {
	if value.IsZero() {
		return validationError(op, field+" is required")
	}
	return nil
}

func requiredJSON(op, field string, value json.RawMessage) error {
	if len(value) == 0 {
		return validationError(op, field+" is required")
	}
	if !json.Valid(value) {
		return validationError(op, field+" must contain valid JSON")
	}
	return nil
}

func optionalJSON(op, field string, value json.RawMessage) error {
	if len(value) == 0 {
		return nil
	}
	if !json.Valid(value) {
		return validationError(op, field+" must contain valid JSON")
	}
	return nil
}

func validationError(op, msg string) *Error {
	return &Error{
		Code:      CodeValidation,
		Op:        op,
		Message:   msg,
		Retryable: false,
	}
}

func (c *Client) logDebug(msg string, kv ...any) {
	if c.options.logger != nil {
		c.options.logger.Debug(msg, kv...)
	}
}

func (c *Client) logInfo(msg string, kv ...any) {
	if c.options.logger != nil {
		c.options.logger.Info(msg, kv...)
	}
}

func (c *Client) logWarn(msg string, kv ...any) {
	if c.options.logger != nil {
		c.options.logger.Warn(msg, kv...)
	}
}

func (c *Client) logError(msg string, kv ...any) {
	if c.options.logger != nil {
		c.options.logger.Error(msg, kv...)
	}
}
