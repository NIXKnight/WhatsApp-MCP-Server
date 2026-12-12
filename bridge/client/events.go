package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/indexer"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

// handleEvent is the central event dispatcher registered with whatsmeow.
func (c *Client) handleEvent(rawEvt interface{}) {
	switch evt := rawEvt.(type) {

	case *events.Connected:
		if c.conn != nil && c.conn.HandleConnected() {
			c.log.Info("whatsapp: connected")
		}

	case *events.Disconnected:
		c.log.Warn("whatsapp: disconnected (transient)")
		if c.conn != nil {
			c.conn.HandleDisconnected()
		}

	case *events.LoggedOut:
		if c.managed {
			if c.conn != nil && c.conn.HandleLoggedOut() {
				c.log.Error("permanent_disconnect")
			}
		} else {
			c.log.Warn("whatsapp: logged out", "reason", evt.Reason)
			if c.conn != nil {
				c.conn.HandleLoggedOut()
			}
		}

	case *events.StreamError:
		c.log.Warn("whatsapp: stream error", "code", evt.Code)
		if c.conn != nil {
			c.conn.HandleStreamError()
		}

	case *events.ConnectFailure:
		// ConnectFailure carries reason codes covering bans, outdated clients,
		// logged-out sessions, and server-side errors. Managed mode commits the
		// terminal transition before emitting its sole fixed application token.
		if c.managed {
			if c.conn != nil && c.conn.HandlePermanentDisconnect("") {
				c.log.Error("permanent_disconnect")
			}
		} else {
			c.log.Error("whatsapp: connect failure",
				"reason", evt.Reason.String(),
				"message", evt.Message,
			)
			if c.conn != nil {
				c.conn.HandlePermanentDisconnect("connect failure: " + evt.Reason.String())
			}
		}

	case *events.TemporaryBan:
		// Account temporarily banned. Do not auto-reconnect during the ban.
		if c.managed {
			if c.conn != nil && c.conn.HandlePermanentDisconnect("") {
				c.log.Error("permanent_disconnect")
			}
		} else {
			c.log.Error("whatsapp: temporary ban",
				"code", evt.Code.String(),
				"expire", evt.Expire,
			)
			if c.conn != nil {
				c.conn.HandlePermanentDisconnect("temporary ban: " + evt.Code.String())
			}
		}

	case *events.ClientOutdated:
		// WhatsApp rejected the connection because the client version is too old.
		if c.managed {
			if c.conn != nil && c.conn.HandlePermanentDisconnect("client outdated") {
				c.log.Error("permanent_disconnect")
			}
		} else {
			c.log.Error("whatsapp: client outdated — update whatsmeow dependency and redeploy")
			if c.conn != nil {
				c.conn.HandlePermanentDisconnect("client outdated")
			}
		}

	case *events.StreamReplaced:
		// Another device connected with the same session keys and took over.
		if c.managed {
			if c.conn != nil && c.conn.HandlePermanentDisconnect("stream replaced by another device") {
				c.log.Error("permanent_disconnect")
			}
		} else {
			c.log.Error("whatsapp: session replaced by another device — manual restart required")
			if c.conn != nil {
				c.conn.HandlePermanentDisconnect("stream replaced by another device")
			}
		}

	case *events.KeepAliveTimeout:
		consecutive := c.keepAlive.RecordFailure()
		c.log.Warn("whatsapp: keep-alive timeout", "consecutive", consecutive)
		if c.keepAlive.ShouldReconnect() {
			c.log.Error("whatsapp: 3 consecutive keep-alive timeouts, forcing reconnect")
			c.keepAlive.Reset()
			if c.WA != nil {
				go func() {
					c.WA.Disconnect()
					// The resulting Disconnected event will fire and trigger scheduleReconnect.
				}()
			}
		}

	case *events.KeepAliveRestored:
		c.keepAlive.Reset()
		c.log.Info("whatsapp: keep-alive restored")

	case *events.Message:
		c.processMessage(evt)

	case *events.Receipt:
		c.processReceipt(evt)

	case *events.HistorySync:
		c.log.Info("whatsapp: history sync received",
			"conversations", len(evt.Data.GetConversations()))
		c.processHistorySync(evt)

	case *events.Contact:
		c.processContact(evt)

	case *events.PushNameSetting:
		c.log.Debug("push name setting received", "name", evt.Action.GetName())

	case *events.PushName:
		c.processPushName(evt)
	}
}

// processMessage handles live incoming and outgoing messages, including message
// edits, revocations, native mention extraction, verified PN/LID alt JIDs, and
// outbound intent reconciliation.
func (c *Client) processMessage(evt *events.Message) {
	if evt == nil || c.Store == nil {
		return
	}

	rawMsg := evt.Message
	if rawMsg == nil {
		rawMsg = evt.RawMessage
	}
	unwrapped := unwrapMessageDeep(rawMsg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	chatObj := evt.Info.Chat.ToNonAD()
	chatJID := chatObj.String()
	senderObj := evt.Info.Sender.ToNonAD()
	senderJID := senderObj.String()
	isGroup := chatObj.Server == types.GroupServer
	self := c.SelfIdentity()
	accountJID := self.AccountJID

	senderAltJID := c.resolveVerifiedSenderAlt(ctx, senderObj, evt.Info.SenderAlt)
	chatAltJID := c.resolveVerifiedLiveChatAlt(ctx, chatObj, isGroup, evt.Info.IsFromMe, evt.Info.SenderAlt, evt.Info.RecipientAlt)

	senderName := evt.Info.PushName
	if senderName == "" {
		senderName = senderObj.User
	}

	pm := unwrapped.GetProtocolMessage()

	// 1. Check for message edit FIRST (do not increment unread or clobber preview).
	isEdit := evt.Info.Edit == types.EditAttributeMessageEdit ||
		(pm != nil && pm.Type != nil && pm.GetType() == waE2E.ProtocolMessage_MESSAGE_EDIT)
	if isEdit {
		targetID := ""
		if pm != nil && pm.GetKey() != nil {
			targetID = pm.GetKey().GetID()
		}
		if targetID == "" {
			return
		}
		editedMsg := unwrapMessageDeep(pm.GetEditedMessage())
		newText := extractMessageText(editedMsg)
		mentions, mentionsKnown, _ := extractNativeMentions(editedMsg)
		editTSMs := pm.GetTimestampMS()
		if editTSMs <= 0 && !evt.Info.Timestamp.IsZero() {
			editTSMs = evt.Info.Timestamp.UnixMilli()
		}
		editedAt := evt.Info.Timestamp
		if editTSMs > 0 {
			editedAt = time.UnixMilli(editTSMs).UTC()
		}
		originKind := store.OriginExternal
		if evt.Info.IsFromMe {
			originKind = store.OriginManualSelf
		}
		if _, err := c.Store.ApplyMessageEdit(ctx, store.MessageEditParams{
			AccountJID:       accountJID,
			TargetMessageID:  targetID,
			EditMessageID:    evt.Info.ID,
			ChatJID:          chatJID,
			ChatAltJID:       chatAltJID,
			Sender:           senderJID,
			SenderAltJID:     senderAltJID,
			SenderName:       senderName,
			PushName:         evt.Info.PushName,
			IsFromMe:         evt.Info.IsFromMe,
			OriginKind:       originKind,
			CaptureSource:    store.CaptureSourceLive,
			NewContent:       newText,
			MentionedJIDs:    mentions,
			MentionsKnown:    mentionsKnown,
			EditTimestampMS:  editTSMs,
			EditedAt:         editedAt,
			MessageTimestamp: evt.Info.Timestamp,
		}); err != nil {
			c.log.Warn("message edit persistence failed", "class", "store_failed", "chat", chatJID)
		}
		return
	}

	// 2. Check for message revocation SECOND (always check pm.Type != nil because
	// ProtocolMessage_REVOKE == 0). Do not increment unread or clobber preview.
	isRevoke := evt.Info.Edit == types.EditAttributeSenderRevoke ||
		evt.Info.Edit == types.EditAttributeAdminRevoke ||
		(pm != nil && pm.Type != nil && pm.GetType() == waE2E.ProtocolMessage_REVOKE)
	if isRevoke {
		targetID := ""
		if pm != nil && pm.GetKey() != nil {
			targetID = pm.GetKey().GetID()
		}
		if targetID == "" {
			return
		}
		revokedBy := store.RevokedByUnknown
		switch {
		case evt.Info.Edit == types.EditAttributeAdminRevoke:
			revokedBy = store.RevokedByAdmin
		case evt.Info.Edit == types.EditAttributeSenderRevoke || (pm != nil && pm.GetKey() != nil && pm.GetKey().GetFromMe()):
			revokedBy = store.RevokedBySender
		}
		originKind := store.OriginExternal
		if evt.Info.IsFromMe {
			originKind = store.OriginManualSelf
		}
		revokedAt := evt.Info.Timestamp
		if revokedAt.IsZero() {
			revokedAt = time.Now().UTC()
		}
		if _, err := c.Store.ApplyMessageRevoke(ctx, store.MessageRevokeParams{
			AccountJID:       accountJID,
			TargetMessageID:  targetID,
			ChatJID:          chatJID,
			ChatAltJID:       chatAltJID,
			Sender:           senderJID,
			SenderAltJID:     senderAltJID,
			IsFromMe:         evt.Info.IsFromMe,
			OriginKind:       originKind,
			CaptureSource:    store.CaptureSourceLive,
			RevokedAt:        revokedAt,
			RevokedBy:        revokedBy,
			RevokedActorJID:  senderJID,
			MessageTimestamp: evt.Info.Timestamp,
		}); err != nil {
			c.log.Warn("message revoke persistence failed", "class", "store_failed", "chat", chatJID)
		}
		return
	}

	// 3. Normal live message.
	content, quotedID, quotedParticipant := extractTextContent(unwrapped)
	mentions, mentionsKnown, isForwarded := extractNativeMentions(unwrapped)
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(unwrapped)

	if content == "" && mediaType == "" {
		return
	}

	chatName := c.resolveChatName(chatObj, isGroup, senderName)
	preview := content
	if preview == "" && mediaType != "" {
		preview = fmt.Sprintf("[%s]", mediaType)
	}

	originKind := store.OriginExternal
	originCaller := ""
	outboundIntentKey := ""
	isBridgeOrigin := false
	captureSource := store.CaptureSourceLive

	if evt.Info.IsFromMe {
		candidates := dedupNonEmptyStrings(chatJID, chatAltJID)
		aliases := c.ExpandVerifiedAliases(ctx, candidates)
		reconciledIntent, matched, rerr := c.Store.ReconcileOutboundByMessageID(ctx, store.ReconcileSendParams{
			AccountJID:          accountJID,
			MessageID:           evt.Info.ID,
			Via:                 store.ReconciledViaMessageEvent,
			VerifiedChatAliases: aliases,
			ObservedAt:          evt.Info.Timestamp,
			ChatJID:             chatJID,
			ChatAltJID:          chatAltJID,
			SenderJID:           senderJID,
			SenderAltJID:        senderAltJID,
			SenderName:          senderName,
		})
		if rerr != nil {
			c.log.Warn("outbound message reconciliation failed", "class", "store_failed")
		} else if matched && reconciledIntent != nil {
			storedChat := reconciledIntent.ChatJID
			if storedChat == "" {
				storedChat = chatJID
			}
			_ = c.Store.EnsureChat(ctx, storedChat, chatName, isGroup, evt.Info.Timestamp, preview)
			c.captureMedia(ctx, unwrapped, evt.Info.ID, storedChat, mediaType, filename, url, fileLength)
			c.captureLinks(ctx, content, evt.Info.ID, storedChat, senderJID, evt.Info.Timestamp)
			return
		}

		found, callerID, intentKey, lerr := c.Store.LookupOutboundOrigin(ctx, accountJID, evt.Info.ID, aliases)
		if lerr != nil {
			c.log.Warn("outbound origin lookup failed", "class", "store_failed")
		}
		if found {
			originKind = store.OriginBridgeAPI
			originCaller = callerID
			outboundIntentKey = intentKey
			isBridgeOrigin = true
			captureSource = store.CaptureSourceOutboundAPI
		} else {
			originKind = store.OriginManualSelf
			isBridgeOrigin = false
			captureSource = store.CaptureSourceLive
		}
	}

	if err := c.Store.EnsureChat(ctx, chatJID, chatName, isGroup, time.Time{}, ""); err != nil {
		c.log.Warn("failed to ensure chat", "jid", chatJID, "err", err)
	}

	msg := &store.MessageRow{
		ID:                evt.Info.ID,
		ChatJID:           chatJID,
		Sender:            senderJID,
		SenderName:        senderName,
		Content:           content,
		Timestamp:         evt.Info.Timestamp,
		IsFromMe:          evt.Info.IsFromMe,
		MediaType:         mediaType,
		Filename:          filename,
		URL:               url,
		MediaKey:          mediaKey,
		FileSHA256:        fileSHA256,
		FileEncSHA256:     fileEncSHA256,
		FileLength:        int64(fileLength),
		PushName:          evt.Info.PushName,
		QuotedMessageID:   quotedID,
		QuotedParticipant: quotedParticipant,
		AccountJID:        accountJID,
		ChatAltJID:        chatAltJID,
		SenderAltJID:      senderAltJID,
		MentionedJIDs:     mentions,
		MentionsKnown:     mentionsKnown,
		IsForwarded:       isForwarded,
		IsBridgeOrigin:    isBridgeOrigin,
		OriginKind:        originKind,
		OriginCaller:      originCaller,
		OutboundIntentKey: outboundIntentKey,
		CaptureSource:     captureSource,
		Revision:          1,
	}

	outcome, err := c.Store.IngestMessage(ctx, msg)
	if err != nil {
		c.log.Warn("message persistence failed", "class", "store_failed")
		return
	}
	if outcome.Result == store.MessageSkipped {
		return
	}

	storedChatJID := outcome.ChatJID
	if storedChatJID == "" {
		storedChatJID = chatJID
	}

	if !evt.Info.IsFromMe && outcome.Result == store.MessageInserted {
		if err := c.Store.IncrementUnread(storedChatJID); err != nil {
			c.log.Warn("failed to increment unread", "jid", storedChatJID, "err", err)
		}
	}

	direction := "←"
	if evt.Info.IsFromMe {
		direction = "→"
	}
	msgKind := "text"
	if mediaType != "" {
		msgKind = mediaType
	}
	// Never log message body or sensitive credentials.
	c.log.Info("message stored",
		"direction", direction,
		"chat", storedChatJID,
		"kind", msgKind,
		"origin_kind", originKind,
	)

	// Enrichment capture: populate messages_media (for the downloader/transcriber
	// workers) and extract links from the text body.
	c.captureMedia(ctx, unwrapped, evt.Info.ID, storedChatJID, mediaType, filename, url, fileLength)
	c.captureLinks(ctx, content, evt.Info.ID, storedChatJID, senderJID, evt.Info.Timestamp)
}

// processReceipt accepts only evidence of delivery to the destination.
// Retry requests and sender/self-device sync are not delivery confirmations.
func (c *Client) processReceipt(evt *events.Receipt) {
	if evt == nil || c.Store == nil || len(evt.MessageIDs) == 0 {
		return
	}
	switch evt.Type {
	case types.ReceiptTypeDelivered, types.ReceiptTypeRead, types.ReceiptTypePlayed:
	default:
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	chatObj := evt.Chat.ToNonAD()
	if chatObj.IsEmpty() || chatObj.User == "" {
		return
	}
	chatJID := chatObj.String()
	chatAlt := c.resolveVerifiedLiveChatAlt(ctx, chatObj, chatObj.Server == types.GroupServer, evt.IsFromMe, evt.SenderAlt, evt.RecipientAlt)
	aliases := c.ExpandVerifiedAliases(ctx, dedupNonEmptyStrings(chatJID, chatAlt))

	self := c.SelfIdentity()
	senderAlt := ""
	if self.LIDJID != "" && self.LIDJID != self.AccountJID {
		senderAlt = self.LIDJID
	}

	for _, msgID := range evt.MessageIDs {
		if msgID == "" {
			continue
		}
		if _, _, err := c.Store.ReconcileOutboundByMessageID(ctx, store.ReconcileSendParams{
			AccountJID:          self.AccountJID,
			MessageID:           msgID,
			Via:                 store.ReconciledViaReceiptEvent,
			VerifiedChatAliases: aliases,
			ObservedAt:          evt.Timestamp,
			ChatJID:             chatJID,
			ChatAltJID:          chatAlt,
			SenderJID:           self.AccountJID,
			SenderAltJID:        senderAlt,
		}); err != nil {
			c.log.Warn("receipt outbound reconciliation failed", "class", "store_failed")
		}
	}
}

// captureMedia writes the normalized messages_media row for a media message.
// It is a no-op for non-media messages. The messages_media FK references
// messages(id, chat_jid), so the parent message must already be upserted.
func (c *Client) captureMedia(ctx context.Context, msg *waE2E.Message, msgID, chatJID, mediaType, filename, url string, fileLength uint64) error {
	if mediaType == "" || c.Store == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	mediaKey, fileSHA256, fileEncSHA256 := extractMediaCrypto(msg)
	media := &store.MediaRow{
		MessageID:     msgID,
		ChatJID:       chatJID,
		MediaType:     mediaType,
		MimeType:      extractMediaMime(msg),
		Filename:      filename,
		FileLength:    int64(fileLength),
		MediaKey:      mediaKey,
		FileSHA256:    fileSHA256,
		FileEncSHA256: fileEncSHA256,
		URL:           url,
		DirectPath:    extractMediaDirectPath(msg),
	}
	if err := c.Store.UpsertMessageMedia(media); err != nil {
		c.log.Warn("failed to upsert messages_media", "class", "store_failed")
		return err
	}
	return nil
}

// captureLinks extracts URLs from message text and persists one links row per
// distinct URL. Non-text or link-free messages produce no rows.
func (c *Client) captureLinks(ctx context.Context, content, msgID, chatJID, sender string, ts time.Time) error {
	if content == "" || c.Store == nil {
		return nil
	}
	var captureErr error
	for _, l := range indexer.ExtractLinks(content) {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := &store.LinkRow{
			URL:       l.URL,
			Platform:  l.Platform,
			SenderJID: sender,
			ChatJID:   chatJID,
			MessageID: msgID,
			Timestamp: ts,
		}
		if err := c.Store.InsertLink(row); err != nil {
			c.log.Warn("failed to insert link", "class", "store_failed")
			captureErr = err
		}
	}
	return captureErr
}

// processHistorySync iterates over synced conversations and stores messages,
// routing edits, revocations, verified PN/LID alt JIDs, native mentions, and
// outbound reconciliation through the monotonic store primitives.
func (c *Client) processHistorySync(evt *events.HistorySync) {
	if evt == nil || evt.Data == nil || c.Store == nil {
		return
	}

	self := c.SelfIdentity()
	accountJID := self.AccountJID
	stored, failed := 0, 0

	for _, conv := range evt.Data.GetConversations() {
		parsedChat, err := types.ParseJID(conv.GetID())
		if err != nil || parsedChat.IsEmpty() {
			failed += len(conv.GetMessages())
			continue
		}
		chatObj := parsedChat.ToNonAD()
		chatJID := chatObj.String()
		isGroup := chatObj.Server == types.GroupServer
		chatName := c.resolveHistoryConvName(conv, chatObj, isGroup)

		// Conversation setup and preview updates have independent budgets.
		setupCtx, cancelSetup := context.WithTimeout(context.Background(), 10*time.Second)
		chatAltJID := c.resolveHistoryConvAltJID(setupCtx, conv, chatObj, isGroup)
		err = c.Store.EnsureChat(setupCtx, chatJID, chatName, isGroup, time.Time{}, "")
		cancelSetup()
		if err != nil {
			failed += len(conv.GetMessages())
			continue
		}

		var latestTime time.Time
		var latestPreview string

		processItem := func(wm *waWeb.WebMessageInfo) error {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			var ts time.Time
			if rawTS := wm.GetMessageTimestamp(); rawTS > 0 {
				ts = time.Unix(int64(rawTS), 0).UTC()
			}

			key := wm.GetKey()
			msgID := ""
			isFromMe := false
			if key != nil {
				msgID = key.GetID()
				isFromMe = key.GetFromMe()
			}

			senderJID := ""
			if isFromMe {
				senderJID = accountJID
			} else if key != nil && key.GetParticipant() != "" {
				senderJID = normalizeNonADJIDString(key.GetParticipant())
			} else if wm.GetParticipant() != "" {
				senderJID = normalizeNonADJIDString(wm.GetParticipant())
			} else if !isGroup {
				senderJID = chatJID
			}

			senderAltJID := c.resolveHistorySenderAltJID(ctx, senderJID, isFromMe, isGroup, chatAltJID, self)

			// 1. HistorySync revoke stub (WebMessageInfo_REVOKE / ADMIN_REVOKE).
			if wm.MessageStubType != nil &&
				(wm.GetMessageStubType() == waWeb.WebMessageInfo_REVOKE ||
					wm.GetMessageStubType() == waWeb.WebMessageInfo_ADMIN_REVOKE) {
				if msgID == "" {
					return nil
				}
				revokedBy := store.RevokedByUnknown
				if wm.GetMessageStubType() == waWeb.WebMessageInfo_ADMIN_REVOKE {
					revokedBy = store.RevokedByAdmin
				} else if isFromMe {
					revokedBy = store.RevokedBySender
				}
				originKind := store.OriginExternal
				if isFromMe {
					originKind = store.OriginUnknown
				}
				_, err := c.Store.ApplyMessageRevoke(ctx, store.MessageRevokeParams{
					AccountJID:       accountJID,
					TargetMessageID:  msgID,
					ChatJID:          chatJID,
					ChatAltJID:       chatAltJID,
					Sender:           senderJID,
					SenderAltJID:     senderAltJID,
					IsFromMe:         isFromMe,
					OriginKind:       originKind,
					CaptureSource:    store.CaptureSourceHistorySync,
					RevokedAt:        ts,
					RevokedBy:        revokedBy,
					RevokedActorJID:  senderJID,
					MessageTimestamp: ts,
				})
				return err
			}

			unwrapped := unwrapMessageDeep(wm.GetMessage())
			pm := unwrapped.GetProtocolMessage()

			// 2. HistorySync ProtocolMessage_MESSAGE_EDIT.
			if pm != nil && pm.Type != nil && pm.GetType() == waE2E.ProtocolMessage_MESSAGE_EDIT {
				targetID := ""
				if pm.GetKey() != nil {
					targetID = pm.GetKey().GetID()
				}
				if targetID == "" {
					return nil
				}
				editedMsg := unwrapMessageDeep(pm.GetEditedMessage())
				newText := extractMessageText(editedMsg)
				mentions, mentionsKnown, _ := extractNativeMentions(editedMsg)
				editTSMs := pm.GetTimestampMS()
				if editTSMs <= 0 && !ts.IsZero() {
					editTSMs = ts.UnixMilli()
				}
				editedAt := ts
				if editTSMs > 0 {
					editedAt = time.UnixMilli(editTSMs).UTC()
				}
				originKind := store.OriginExternal
				if isFromMe {
					originKind = store.OriginUnknown
				}
				_, err := c.Store.ApplyMessageEdit(ctx, store.MessageEditParams{
					AccountJID:       accountJID,
					TargetMessageID:  targetID,
					EditMessageID:    msgID,
					ChatJID:          chatJID,
					ChatAltJID:       chatAltJID,
					Sender:           senderJID,
					SenderAltJID:     senderAltJID,
					SenderName:       wm.GetPushName(),
					PushName:         wm.GetPushName(),
					IsFromMe:         isFromMe,
					OriginKind:       originKind,
					CaptureSource:    store.CaptureSourceHistorySync,
					NewContent:       newText,
					MentionedJIDs:    mentions,
					MentionsKnown:    mentionsKnown,
					EditTimestampMS:  editTSMs,
					EditedAt:         editedAt,
					MessageTimestamp: ts,
				})
				return err
			}

			// 3. HistorySync ProtocolMessage_REVOKE.
			if pm != nil && pm.Type != nil && pm.GetType() == waE2E.ProtocolMessage_REVOKE {
				targetID := ""
				if pm.GetKey() != nil {
					targetID = pm.GetKey().GetID()
				}
				if targetID == "" {
					return nil
				}
				revokedBy := store.RevokedByUnknown
				if pm.GetKey() != nil && pm.GetKey().GetFromMe() {
					revokedBy = store.RevokedBySender
				}
				originKind := store.OriginExternal
				if isFromMe {
					originKind = store.OriginUnknown
				}
				_, err := c.Store.ApplyMessageRevoke(ctx, store.MessageRevokeParams{
					AccountJID:       accountJID,
					TargetMessageID:  targetID,
					ChatJID:          chatJID,
					ChatAltJID:       chatAltJID,
					Sender:           senderJID,
					SenderAltJID:     senderAltJID,
					IsFromMe:         isFromMe,
					OriginKind:       originKind,
					CaptureSource:    store.CaptureSourceHistorySync,
					RevokedAt:        ts,
					RevokedBy:        revokedBy,
					RevokedActorJID:  senderJID,
					MessageTimestamp: ts,
				})
				return err
			}

			// 4. Normal HistorySync message.
			if msgID == "" {
				return nil
			}

			content, quotedID, quotedParticipant := extractTextContent(unwrapped)
			mentions, mentionsKnown, isForwarded := extractNativeMentions(unwrapped)
			mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(unwrapped)
			pushName := wm.GetPushName()

			if content == "" && mediaType == "" {
				return nil
			}

			originKind := store.OriginExternal
			originCaller := ""
			outboundIntentKey := ""
			isBridgeOrigin := false

			capture := func(storedChat string) error {
				stored++
				if storedChat == "" {
					storedChat = chatJID
				}
				if ts.After(latestTime) {
					latestTime = ts
					latestPreview = content
					if content == "" && mediaType != "" {
						latestPreview = fmt.Sprintf("[%s]", mediaType)
					}
				}
				mediaErr := c.captureMedia(ctx, unwrapped, msgID, storedChat, mediaType, filename, url, fileLength)
				linkErr := c.captureLinks(ctx, content, msgID, storedChat, senderJID, ts)
				return errors.Join(mediaErr, linkErr, ctx.Err())
			}

			var attributionErr error
			if isFromMe {
				candidates := dedupNonEmptyStrings(chatJID, chatAltJID)
				aliases := c.ExpandVerifiedAliases(ctx, candidates)
				reconciledIntent, matched, rerr := c.Store.ReconcileOutboundByMessageID(ctx, store.ReconcileSendParams{
					AccountJID:          accountJID,
					MessageID:           msgID,
					Via:                 store.ReconciledViaHistorySync,
					ObservedAt:          ts,
					ChatJID:             chatJID,
					ChatAltJID:          chatAltJID,
					VerifiedChatAliases: aliases,
					SenderJID:           senderJID,
					SenderAltJID:        senderAltJID,
					SenderName:          pushName,
				})
				if rerr == nil && matched && reconciledIntent != nil {
					return capture(reconciledIntent.ChatJID)
				}

				found, callerID, intentKey, lerr := c.Store.LookupOutboundOrigin(ctx, accountJID, msgID, aliases)
				attributionErr = errors.Join(rerr, lerr)
				if found {
					originKind = store.OriginBridgeAPI
					originCaller = callerID
					outboundIntentKey = intentKey
					isBridgeOrigin = true
				} else {
					// Never fabricate manual_self or bridge_api for unattributed history.
					originKind = store.OriginUnknown
					isBridgeOrigin = false
				}
			}

			msg := &store.MessageRow{
				ID:                msgID,
				ChatJID:           chatJID,
				Sender:            senderJID,
				SenderName:        pushName,
				Content:           content,
				Timestamp:         ts,
				IsFromMe:          isFromMe,
				MediaType:         mediaType,
				Filename:          filename,
				URL:               url,
				MediaKey:          mediaKey,
				FileSHA256:        fileSHA256,
				FileEncSHA256:     fileEncSHA256,
				FileLength:        int64(fileLength),
				PushName:          pushName,
				QuotedMessageID:   quotedID,
				QuotedParticipant: quotedParticipant,
				AccountJID:        accountJID,
				ChatAltJID:        chatAltJID,
				SenderAltJID:      senderAltJID,
				MentionedJIDs:     mentions,
				MentionsKnown:     mentionsKnown,
				IsForwarded:       isForwarded,
				IsBridgeOrigin:    isBridgeOrigin,
				OriginKind:        originKind,
				OriginCaller:      originCaller,
				OutboundIntentKey: outboundIntentKey,
				CaptureSource:     store.CaptureSourceHistorySync,
				Revision:          1,
			}

			outcome, err := c.Store.IngestMessage(ctx, msg)
			if err != nil || outcome.Result == store.MessageSkipped {
				return errors.Join(attributionErr, err)
			}
			return errors.Join(attributionErr, capture(outcome.ChatJID))
		}

		for _, histMsg := range conv.GetMessages() {
			if wm := histMsg.GetMessage(); wm != nil {
				if err := processItem(wm); err != nil {
					failed++
				}
			}
		}
		if !latestTime.IsZero() {
			updateCtx, cancelUpdate := context.WithTimeout(context.Background(), 10*time.Second)
			err := c.Store.EnsureChat(updateCtx, chatJID, chatName, isGroup, latestTime, latestPreview)
			cancelUpdate()
			if err != nil {
				c.log.Warn("history sync: failed to update chat", "class", "store_failed")
			}
		}
	}
	if failed > 0 {
		c.log.Warn("history sync complete with failures", "stored", stored, "failed", failed)
		return
	}
	c.log.Info("history sync complete", "stored", stored)
}

// processContact stores a contact from a Contact event.
func (c *Client) processContact(evt *events.Contact) {
	if evt == nil || c.Store == nil {
		return
	}
	jidObj := evt.JID.ToNonAD()
	jid := jidObj.String()
	name := evt.Action.GetFullName()
	notify := evt.Action.GetFirstName()
	phone := jidObj.User
	if err := c.Store.UpsertContact(jid, name, notify, phone); err != nil {
		c.log.Warn("failed to upsert contact", "jid", jid, "err", err)
	}
}

// processPushName stores/updates a contact entry from a push name event.
func (c *Client) processPushName(evt *events.PushName) {
	if evt == nil || c.Store == nil {
		return
	}
	jidObj := evt.JID.ToNonAD()
	jid := jidObj.String()
	name := evt.NewPushName
	phone := jidObj.User
	if err := c.Store.UpsertContact(jid, name, name, phone); err != nil {
		c.log.Warn("failed to upsert push name contact", "jid", jid, "err", err)
	}
}

// resolveChatName resolves a display name for a chat, falling back through
// group info, contact store, and finally the bare JID user segment.
func (c *Client) resolveChatName(jid types.JID, isGroup bool, pushName string) string {
	if isGroup {
		if gi, err := c.GetGroupInfo(context.Background(), jid); err == nil && gi != nil && gi.Name != "" {
			return gi.Name
		}
		return fmt.Sprintf("Group %s", jid.User)
	}

	if fullName := c.getContactName(context.Background(), jid); fullName != "" {
		return fullName
	}
	if pushName != "" {
		return pushName
	}
	return jid.User
}

// resolveHistoryConvName extracts the best available name from a history sync
// conversation proto.
func (c *Client) resolveHistoryConvName(conv interface{ GetDisplayName() string }, jid types.JID, isGroup bool) string {
	if dn := conv.GetDisplayName(); dn != "" {
		return dn
	}
	return c.resolveChatName(jid, isGroup, "")
}

func (c *Client) resolveVerifiedSenderAlt(ctx context.Context, senderObj, evtSenderAlt types.JID) string {
	senderStr := senderObj.String()
	if !evtSenderAlt.IsEmpty() {
		alt := evtSenderAlt.ToNonAD().String()
		if alt != "" && alt != senderStr {
			return alt
		}
	}
	if alt := c.ResolveAltJID(ctx, senderObj); !alt.IsEmpty() {
		if s := alt.String(); s != senderStr {
			return s
		}
	}
	return ""
}

func (c *Client) resolveVerifiedLiveChatAlt(ctx context.Context, chatObj types.JID, isGroup, isFromMe bool, evtSenderAlt, evtRecipientAlt types.JID) string {
	if isGroup {
		return ""
	}
	chatStr := chatObj.String()
	if isFromMe {
		if !evtRecipientAlt.IsEmpty() {
			if alt := evtRecipientAlt.ToNonAD().String(); alt != "" && alt != chatStr {
				return alt
			}
		}
	} else {
		if !evtSenderAlt.IsEmpty() {
			if alt := evtSenderAlt.ToNonAD().String(); alt != "" && alt != chatStr {
				return alt
			}
		}
	}
	if alt := c.ResolveAltJID(ctx, chatObj); !alt.IsEmpty() {
		if s := alt.String(); s != chatStr {
			return s
		}
	}
	return ""
}

func (c *Client) resolveHistoryConvAltJID(ctx context.Context, conv *waHistorySync.Conversation, chatObj types.JID, isGroup bool) string {
	if isGroup {
		return ""
	}
	chatStr := chatObj.String()
	if pn := normalizeNonADJIDString(conv.GetPnJID()); pn != "" && pn != chatStr {
		return pn
	}
	if lid := normalizeNonADJIDString(conv.GetLidJID()); lid != "" && lid != chatStr {
		return lid
	}
	if alt := c.ResolveAltJID(ctx, chatObj); !alt.IsEmpty() {
		if s := alt.String(); s != chatStr {
			return s
		}
	}
	return ""
}

func (c *Client) resolveHistorySenderAltJID(ctx context.Context, senderJID string, isFromMe, isGroup bool, chatAltJID string, self SelfIdentity) string {
	if senderJID == "" {
		return ""
	}
	if isFromMe {
		if self.LIDJID != "" && self.LIDJID != senderJID {
			return self.LIDJID
		}
		if self.PhoneJID != "" && self.PhoneJID != senderJID {
			return self.PhoneJID
		}
	} else if !isGroup && chatAltJID != "" && chatAltJID != senderJID {
		return chatAltJID
	}
	if parsed, err := types.ParseJID(senderJID); err == nil && !parsed.IsEmpty() {
		if alt := c.ResolveAltJID(ctx, parsed); !alt.IsEmpty() {
			if s := alt.String(); s != senderJID {
				return s
			}
		}
	}
	return ""
}

func normalizeNonADJIDString(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := types.ParseJID(trimmed)
	if err != nil || parsed.IsEmpty() || parsed.User == "" || parsed.Server == "" {
		return ""
	}
	return parsed.ToNonAD().String()
}

func dedupNonEmptyStrings(vals ...string) []string {
	out := make([]string, 0, len(vals))
	seen := make(map[string]struct{}, len(vals))
	for _, v := range vals {
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

// ---- Proto extraction helpers ------------------------------------------

// unwrapMessageDeep iteratively strips WhatsApp envelope wrappers
// (DeviceSentMessage, EphemeralMessage, ViewOnceMessage*, DocumentWithCaptionMessage,
// EditedMessage, etc.) while preserving inner ProtocolMessage nodes.
func unwrapMessageDeep(msg *waE2E.Message) *waE2E.Message {
	cur := msg
	for range 8 {
		if cur == nil {
			return nil
		}
		next := events.UnwrapMessage(cur)
		if next == nil || next == cur {
			return cur
		}
		cur = next
	}
	return cur
}

// extractTopLevelContextInfo returns the ContextInfo of the unwrapped top-level
// message node and whether the message node is a recognized content type whose
// native mention metadata can be definitively inspected. It NEVER descends into
// ContextInfo.QuotedMessage.
func extractTopLevelContextInfo(msg *waE2E.Message) (*waE2E.ContextInfo, bool) {
	u := unwrapMessageDeep(msg)
	if u == nil {
		return nil, false
	}

	switch {
	case u.Conversation != nil:
		return nil, true
	case u.GetExtendedTextMessage() != nil:
		return u.GetExtendedTextMessage().GetContextInfo(), true
	case u.GetImageMessage() != nil:
		return u.GetImageMessage().GetContextInfo(), true
	case u.GetVideoMessage() != nil:
		return u.GetVideoMessage().GetContextInfo(), true
	case u.GetPtvMessage() != nil:
		return u.GetPtvMessage().GetContextInfo(), true
	case u.GetDocumentMessage() != nil:
		return u.GetDocumentMessage().GetContextInfo(), true
	case u.GetAudioMessage() != nil:
		return u.GetAudioMessage().GetContextInfo(), true
	case u.GetStickerMessage() != nil:
		return u.GetStickerMessage().GetContextInfo(), true
	case u.GetContactMessage() != nil:
		return u.GetContactMessage().GetContextInfo(), true
	case u.GetContactsArrayMessage() != nil:
		return u.GetContactsArrayMessage().GetContextInfo(), true
	case u.GetLocationMessage() != nil:
		return u.GetLocationMessage().GetContextInfo(), true
	case u.GetLiveLocationMessage() != nil:
		return u.GetLiveLocationMessage().GetContextInfo(), true
	case u.GetPollCreationMessage() != nil:
		return u.GetPollCreationMessage().GetContextInfo(), true
	case u.GetPollCreationMessageV2() != nil:
		return u.GetPollCreationMessageV2().GetContextInfo(), true
	case u.GetPollCreationMessageV3() != nil:
		return u.GetPollCreationMessageV3().GetContextInfo(), true
	case u.GetPollCreationMessageV5() != nil:
		return u.GetPollCreationMessageV5().GetContextInfo(), true
	case u.GetEventMessage() != nil:
		return u.GetEventMessage().GetContextInfo(), true
	case u.GetButtonsMessage() != nil:
		return u.GetButtonsMessage().GetContextInfo(), true
	case u.GetTemplateMessage() != nil:
		return u.GetTemplateMessage().GetContextInfo(), true
	case u.GetInteractiveMessage() != nil:
		return u.GetInteractiveMessage().GetContextInfo(), true
	case u.GetListMessage() != nil:
		return u.GetListMessage().GetContextInfo(), true
	default:
		return nil, false
	}
}

// extractNativeMentions inspects ONLY the unwrapped top-level message node's
// ContextInfo.MentionedJID. It never scans message text for "@", never inspects
// ContextInfo.QuotedMessage, and suppresses forwarded historical mentions when
// IsForwarded || ForwardingScore > 0.
func extractNativeMentions(msg *waE2E.Message) (mentions []string, known bool, isForwarded bool) {
	ci, supported := extractTopLevelContextInfo(msg)
	if !supported {
		return nil, false, false
	}
	if ci != nil && (ci.GetIsForwarded() || ci.GetForwardingScore() > 0) {
		return []string{}, true, true
	}
	if ci == nil {
		return []string{}, true, false
	}

	raw := ci.GetMentionedJID()
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, entry := range raw {
		norm := normalizeNonADJIDString(entry)
		if norm == "" {
			continue
		}
		if _, ok := seen[norm]; ok {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out, true, false
}

// extractMessageText extracts the text body or media caption from an unwrapped
// waE2E.Message proto.
func extractMessageText(msg *waE2E.Message) string {
	u := unwrapMessageDeep(msg)
	if u == nil {
		return ""
	}
	switch {
	case u.GetConversation() != "":
		return u.GetConversation()
	case u.GetExtendedTextMessage() != nil:
		return u.GetExtendedTextMessage().GetText()
	case u.GetImageMessage() != nil:
		return u.GetImageMessage().GetCaption()
	case u.GetVideoMessage() != nil:
		return u.GetVideoMessage().GetCaption()
	case u.GetPtvMessage() != nil:
		return u.GetPtvMessage().GetCaption()
	case u.GetDocumentMessage() != nil:
		return u.GetDocumentMessage().GetCaption()
	case u.GetLiveLocationMessage() != nil:
		return u.GetLiveLocationMessage().GetCaption()
	default:
		return ""
	}
}

// extractQuoteInfo extracts the quoted stanza ID and non-AD participant JID
// (preserving PN vs LID server) from the unwrapped top-level message node's
// ContextInfo.
func extractQuoteInfo(msg *waE2E.Message) (stanzaID, participant string) {
	ci, _ := extractTopLevelContextInfo(msg)
	if ci == nil {
		return "", ""
	}
	stanzaID = ci.GetStanzaID()
	rawPart := strings.TrimSpace(ci.GetParticipant())
	if rawPart != "" {
		if norm := normalizeNonADJIDString(rawPart); norm != "" {
			participant = norm
		} else {
			participant = rawPart
		}
	}
	return stanzaID, participant
}

// extractTextContent returns the text body/caption plus quoted message info
// from a waE2E.Message proto.
func extractTextContent(msg *waE2E.Message) (text, quotedID, quotedParticipant string) {
	u := unwrapMessageDeep(msg)
	if u == nil {
		return "", "", ""
	}
	text = extractMessageText(u)
	quotedID, quotedParticipant = extractQuoteInfo(u)
	return text, quotedID, quotedParticipant
}

// extractMediaInfo returns media metadata fields from an unwrapped waE2E.Message proto.
func extractMediaInfo(msg *waE2E.Message) (
	mediaType, filename, url string,
	mediaKey, fileSHA256, fileEncSHA256 []byte,
	fileLength uint64,
) {
	u := unwrapMessageDeep(msg)
	if u == nil {
		return
	}

	if img := u.GetImageMessage(); img != nil {
		ext := mimeToExt(img.GetMimetype(), ".jpg")
		return "image", "image_" + nowStamp() + ext,
			img.GetURL(), img.GetMediaKey(), img.GetFileSHA256(), img.GetFileEncSHA256(), img.GetFileLength()
	}

	if vid := u.GetVideoMessage(); vid != nil {
		ext := mimeToExt(vid.GetMimetype(), ".mp4")
		return "video", "video_" + nowStamp() + ext,
			vid.GetURL(), vid.GetMediaKey(), vid.GetFileSHA256(), vid.GetFileEncSHA256(), vid.GetFileLength()
	}

	if ptv := u.GetPtvMessage(); ptv != nil {
		ext := mimeToExt(ptv.GetMimetype(), ".mp4")
		return "video", "ptv_" + nowStamp() + ext,
			ptv.GetURL(), ptv.GetMediaKey(), ptv.GetFileSHA256(), ptv.GetFileEncSHA256(), ptv.GetFileLength()
	}

	if aud := u.GetAudioMessage(); aud != nil {
		return "audio", "audio_" + nowStamp() + ".ogg",
			aud.GetURL(), aud.GetMediaKey(), aud.GetFileSHA256(), aud.GetFileEncSHA256(), aud.GetFileLength()
	}

	if doc := u.GetDocumentMessage(); doc != nil {
		fn := doc.GetFileName()
		if fn == "" {
			fn = "document_" + nowStamp()
		}
		return "document", fn,
			doc.GetURL(), doc.GetMediaKey(), doc.GetFileSHA256(), doc.GetFileEncSHA256(), doc.GetFileLength()
	}

	return
}

// extractMediaCrypto returns the decryption material for whichever media
// sub-message is present, mirroring the set captured by extractMediaInfo.
func extractMediaCrypto(msg *waE2E.Message) (mediaKey, fileSHA256, fileEncSHA256 []byte) {
	u := unwrapMessageDeep(msg)
	if u == nil {
		return
	}
	switch {
	case u.GetImageMessage() != nil:
		m := u.GetImageMessage()
		return m.GetMediaKey(), m.GetFileSHA256(), m.GetFileEncSHA256()
	case u.GetVideoMessage() != nil:
		m := u.GetVideoMessage()
		return m.GetMediaKey(), m.GetFileSHA256(), m.GetFileEncSHA256()
	case u.GetPtvMessage() != nil:
		m := u.GetPtvMessage()
		return m.GetMediaKey(), m.GetFileSHA256(), m.GetFileEncSHA256()
	case u.GetAudioMessage() != nil:
		m := u.GetAudioMessage()
		return m.GetMediaKey(), m.GetFileSHA256(), m.GetFileEncSHA256()
	case u.GetDocumentMessage() != nil:
		m := u.GetDocumentMessage()
		return m.GetMediaKey(), m.GetFileSHA256(), m.GetFileEncSHA256()
	case u.GetStickerMessage() != nil:
		m := u.GetStickerMessage()
		return m.GetMediaKey(), m.GetFileSHA256(), m.GetFileEncSHA256()
	}
	return
}

// extractMediaMime returns the MIME type of whichever media sub-message is present.
func extractMediaMime(msg *waE2E.Message) string {
	u := unwrapMessageDeep(msg)
	if u == nil {
		return ""
	}
	switch {
	case u.GetImageMessage() != nil:
		return u.GetImageMessage().GetMimetype()
	case u.GetVideoMessage() != nil:
		return u.GetVideoMessage().GetMimetype()
	case u.GetPtvMessage() != nil:
		return u.GetPtvMessage().GetMimetype()
	case u.GetAudioMessage() != nil:
		return u.GetAudioMessage().GetMimetype()
	case u.GetDocumentMessage() != nil:
		return u.GetDocumentMessage().GetMimetype()
	case u.GetStickerMessage() != nil:
		return u.GetStickerMessage().GetMimetype()
	}
	return ""
}

// extractMediaDirectPath returns the server-side direct path of whichever media
// sub-message is present. The downloader prefers this over a re-derivation from
// the public URL.
func extractMediaDirectPath(msg *waE2E.Message) string {
	u := unwrapMessageDeep(msg)
	if u == nil {
		return ""
	}
	switch {
	case u.GetImageMessage() != nil:
		return u.GetImageMessage().GetDirectPath()
	case u.GetVideoMessage() != nil:
		return u.GetVideoMessage().GetDirectPath()
	case u.GetPtvMessage() != nil:
		return u.GetPtvMessage().GetDirectPath()
	case u.GetAudioMessage() != nil:
		return u.GetAudioMessage().GetDirectPath()
	case u.GetDocumentMessage() != nil:
		return u.GetDocumentMessage().GetDirectPath()
	case u.GetStickerMessage() != nil:
		return u.GetStickerMessage().GetDirectPath()
	}
	return ""
}

func nowStamp() string {
	return time.Now().UTC().Format("20060102_150405")
}

func mimeToExt(mime, def string) string {
	switch {
	case strings.Contains(mime, "jpeg") || strings.Contains(mime, "jpg"):
		return ".jpg"
	case strings.Contains(mime, "png"):
		return ".png"
	case strings.Contains(mime, "gif"):
		return ".gif"
	case strings.Contains(mime, "webp"):
		return ".webp"
	case strings.Contains(mime, "mp4"):
		return ".mp4"
	case strings.Contains(mime, "quicktime"):
		return ".mov"
	default:
		return def
	}
}
