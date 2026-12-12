package connector

import (
	"bytes"
	"context"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// HandleMatrixMessage sends text, a file, or either as a thread reply. A
// reply goes under its target's thread, or starts one under the target.
func (c *RoamClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	chatID := string(msg.Portal.ID)
	if _, err := c.chat(ctx, chatID); err != nil {
		return nil, err
	}
	own, ok := c.ownAddress(chatID)
	if !ok {
		return nil, errorf("no address to send from")
	}
	var root *database.Message
	switch {
	case msg.ThreadRoot != nil:
		root = msg.ThreadRoot
	case msg.ReplyTo != nil:
		root = msg.ReplyTo
		if msg.ReplyTo.ThreadRoot != "" {
			if r, err := c.Main.br.DB.Message.GetFirstPartByID(ctx, msg.Portal.Receiver, msg.ReplyTo.ThreadRoot); err == nil && r != nil {
				root = r
			}
		}
	}
	// When the thread's first message is not stored, bridgev2 gives the
	// thread's earliest stored reply as its root: that reply names the
	// thread's own first message and time.
	var threadTS int64
	var rootID networkid.MessageID
	if root != nil {
		rootID = root.ID
		if root.ThreadRoot != "" {
			rootID = root.ThreadRoot
		}
		var thread int64
		threadTS, thread = c.timestampOf(root)
		if thread != 0 {
			threadTS = thread
		}
	}
	// A reply inside a thread names its thread's time itself, which holds
	// when the thread's first message is not stored.
	if msg.ReplyTo != nil {
		if _, thread := c.timestampOf(msg.ReplyTo); thread != 0 {
			threadTS = thread
		}
	}
	if root != nil && threadTS == 0 {
		return nil, errorf("the thread's first message has no time")
	}
	content := roam.Content{ContentType: roam.ContentText, Text: msg.Content.Body}
	if msg.Content.URL != "" || msg.Content.File != nil {
		item, err := c.uploadFile(ctx, own, msg.Content)
		if err != nil {
			return nil, err
		}
		content.Text = ""
		if msg.Content.FileName != "" && msg.Content.Body != msg.Content.FileName {
			content.Text = msg.Content.Body
		}
		// Roam's app names an asset item in a message by its legacy kind, or
		// "blob" (its renderer's item-to-content step); a message naming it
		// "asset" is refused as invalidMessage (live, 2026-12-07).
		ref := item.ItemType
		if ref == "asset" || ref == "" {
			ref = item.Data.LegacyItemType
			if ref == "" {
				ref = "blob"
			}
		}
		content.Items = []roam.ItemRef{{ContentType: roam.ContentItem, ItemID: item.ID, ItemType: ref}}
	}
	now := time.Now()
	out := roam.Message{
		ChatID: chatID, ThreadTimestamp: threadTS, MessageID: newUUIDv7(now), AddressID: own.AddressID,
		SendStatus: "sending", ClientTimestamp: now.UnixMicro(), Version: 1, Content: content,
	}
	echo := make(chan int64, 1)
	c.mu.Lock()
	c.echoes[out.MessageID] = echo
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.echoes, out.MessageID)
		c.mu.Unlock()
	}()
	if err := c.api().SendMessage(ctx, out); err != nil {
		return nil, err
	}
	var ts int64
	select {
	case ts = <-echo:
	case <-time.After(c.Main.Config.EchoWait):
	case <-ctx.Done():
	}
	sent := now
	if ts != 0 {
		sent = UnixMicro(ts)
	}
	row := &database.Message{
		ID: MakeMessageID(out.MessageID), SenderID: MakeUserID(own.AddressID), Timestamp: sent,
		Metadata: &MessageMetadata{Timestamp: ts, ThreadTimestamp: threadTS, Version: 1},
	}
	row.ThreadRoot = rootID
	if len(content.Items) > 0 && content.Text == "" {
		// A file with no caption is the part Roam's own copy of it takes,
		// so an edit or a later read of it finds this one.
		row.PartID = networkid.PartID("item-" + content.Items[0].ItemID)
	}
	resp := &bridgev2.MatrixMessageResponse{DB: row}
	if ts == 0 {
		// An echo that comes after the wait but before bridgev2 saves the
		// row finds no row to give its time to; the row takes it here.
		resp.PostSave = c.keepRememberedTime
	}
	return resp, nil
}

// keepRememberedTime saves the time an echo told after the send stopped
// waiting, once bridgev2 has saved the send's row with none.
func (c *RoamClient) keepRememberedTime(ctx context.Context, row *database.Message) {
	c.mu.Lock()
	ts := c.tsOf[row.ID]
	c.mu.Unlock()
	meta, ok := row.Metadata.(*MessageMetadata)
	if ts == 0 || !ok || meta == nil || meta.Timestamp != 0 {
		return
	}
	meta.Timestamp = ts
	row.Timestamp = UnixMicro(ts)
	if err := c.Main.br.DB.Message.Update(ctx, row); err != nil {
		c.login.Log.Debug().Msg("roam echo time not saved")
	}
}

// uploadFile puts a file at Roam: an asset, its item, the bytes through
// tus, in that order.
func (c *RoamClient) uploadFile(ctx context.Context, own roam.Address, content *event.MessageEventContent) (*roam.Item, error) {
	data, err := c.Main.br.Bot.DownloadMedia(ctx, content.URL, content.File)
	if err != nil {
		return nil, err
	}
	name := content.FileName
	if name == "" {
		name = content.Body
	}
	if name == "" {
		name = "file"
	}
	asset, err := c.api().CreateAsset(ctx, roam.CreateAssetRequest{Name: name, OwnerAddressID: own.AddressID, Purpose: "file"})
	if err != nil {
		return nil, err
	}
	newItem := roam.NewItem{ID: newUUID(), ItemType: "asset", Name: name}
	newItem.Data.AssetID = asset.AssetID
	if content.Info != nil && content.Info.Width > 0 && content.Info.Height > 0 {
		newItem.Data.Dimensions = &roam.Dimensions{Width: float64(content.Info.Width), Height: float64(content.Info.Height)}
	}
	item, err := c.api().CreateItem(ctx, roam.CreateItemRequest{Item: newItem, AddressID: own.AddressID, InitialStatus: "Uploading"})
	if err != nil {
		return nil, err
	}
	if item.ID == "" {
		item.ID, item.ItemType = newItem.ID, newItem.ItemType
	}
	if err := roam.Upload(ctx, c.Main.Config.HTTPClient, c.Main.Config.UploadURL, asset.UploadToken, bytes.NewReader(data), int64(len(data))); err != nil {
		return nil, err
	}
	c.mu.Lock()
	it := *item
	it.Name, it.Data.AssetID = name, asset.AssetID
	c.items[it.ID] = it
	c.mu.Unlock()
	return item, nil
}

// PreHandleMatrixReaction keys a reaction by its emoji: Roam keeps each
// emoji a person adds to a message.
func (c *RoamClient) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	own, _ := c.ownAddress(string(msg.Portal.ID))
	emoji := msg.Content.RelatesTo.Key
	return bridgev2.MatrixReactionPreResponse{SenderID: MakeUserID(own.AddressID), EmojiID: networkid.EmojiID(emoji), Emoji: emoji}, nil
}

// HandleMatrixReaction adds a reaction. A custom emoji goes with its code,
// ":invented::<fileId>:", as Roam's app sends it, so Roam knows which
// picture: one whose picture the client doesn't know in the Chat is
// surely not sent, never sent as a bare name.
func (c *RoamClient) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	chatID := string(msg.Portal.ID)
	key := msg.Content.RelatesTo.Key
	code := c.emojiCode(chatID, key)
	if emojiName(key) != "" && code == "" {
		return nil, bridgev2.WrapErrorInStatus(errorf("no picture known for the custom emoji")).WithIsCertain(true)
	}
	ts, thread := c.timestampOf(msg.TargetMessage)
	if ts == 0 {
		return nil, errorf("the message has no time")
	}
	return &database.Reaction{}, c.api().AddReaction(ctx, roam.ReactionRequest{
		ChatID: chatID, ThreadTimestamp: thread, MessageTimestamp: ts, EmojiText: key, Code: code,
	})
}

func (c *RoamClient) HandleMatrixReactionRemove(ctx context.Context, msg *bridgev2.MatrixReactionRemove) error {
	r := msg.TargetReaction
	if r == nil {
		return errorf("no reaction to take back")
	}
	target, err := c.Main.br.DB.Message.GetPartByID(ctx, msg.Portal.Receiver, r.MessageID, r.MessagePartID)
	if err != nil || target == nil {
		return errorf("the message is not known")
	}
	ts, thread := c.timestampOf(target)
	if ts == 0 {
		return errorf("the message has no time")
	}
	emoji := r.Emoji
	if emoji == "" {
		emoji = string(r.EmojiID)
	}
	// A custom emoji goes with its code too, as Roam's app sends it.
	return c.api().RemoveReaction(ctx, roam.ReactionRequest{
		ChatID: string(msg.Portal.ID), ThreadTimestamp: thread, MessageTimestamp: ts, EmojiText: emoji, Code: c.emojiCode(string(msg.Portal.ID), emoji),
	})
}

// HandleMatrixReadReceipt marks the Chat read through the message the
// receipt names, with the account's own addresses in the Chat.
func (c *RoamClient) HandleMatrixReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt) error {
	chatID := string(msg.Portal.ID)
	var through int64
	if msg.ExactMessage != nil {
		through, _ = c.timestampOf(msg.ExactMessage)
	}
	if through == 0 && !msg.ReadUpTo.IsZero() {
		through = msg.ReadUpTo.UnixMicro()
	}
	if through == 0 {
		return errorf("nothing to mark read through")
	}
	chat, err := c.chat(ctx, chatID)
	if err != nil {
		return err
	}
	ids := chat.ClientAddressIDs
	if len(ids) == 0 {
		if own, ok := c.ownAddress(chatID); ok {
			ids = []string{own.AddressID}
		}
	}
	if err := c.api().UpdateReadThrough(ctx, roam.UpdateReadThrough{ChatID: chatID, ClientReadThrough: through, AddressIDs: ids}); err != nil {
		return err
	}
	c.mu.Lock()
	if st, ok := c.statuses[chatID]; ok && through > st.ClientReadThrough {
		st.ClientReadThrough = through
		c.statuses[chatID] = st
	}
	c.mu.Unlock()
	return nil
}

func (c *RoamClient) HandleMatrixTyping(ctx context.Context, msg *bridgev2.MatrixTyping) error {
	if !msg.IsTyping {
		return nil
	}
	own, ok := c.ownAddress(string(msg.Portal.ID))
	if !ok {
		return nil
	}
	return c.api().SendTypingIndicator(ctx, roam.SendTypingIndicator{ChatID: string(msg.Portal.ID), AddressID: own.AddressID})
}

// editingClient adds editing and deleting the account's own messages. It
// runs only with Config.Edits, which is off.
type editingClient struct{ *RoamClient }

var (
	_ bridgev2.EditHandlingNetworkAPI      = (*editingClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI = (*editingClient)(nil)
)

func (c *editingClient) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	ts, thread := c.timestampOf(msg.EditTarget)
	if ts == 0 {
		return errorf("the message has no time")
	}
	own, _ := c.ownAddress(string(msg.Portal.ID))
	version := 1
	if meta, ok := msg.EditTarget.Metadata.(*MessageMetadata); ok && meta.Version > 0 {
		version = meta.Version
	}
	err := c.api().EditMessage(ctx, roam.EditMessageRequest{
		ChatID: string(msg.Portal.ID), ThreadTimestamp: thread, MessageTimestamp: ts, AddressID: own.AddressID,
		UpdatedContent: roam.Content{ContentType: roam.ContentText, Text: msg.Content.Body}, CurrentVersion: version,
	})
	if err == nil {
		if meta, ok := msg.EditTarget.Metadata.(*MessageMetadata); ok {
			meta.Version = version + 1
		}
	}
	return err
}

func (c *editingClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	ts, thread := c.timestampOf(msg.TargetMessage)
	if ts == 0 {
		return errorf("the message has no time")
	}
	return c.api().DeleteMessage(ctx, roam.DeleteMessageRequest{ChatID: string(msg.Portal.ID), ThreadTimestamp: thread, MessageTimestamp: ts})
}
