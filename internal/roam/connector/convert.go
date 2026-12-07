package connector

import (
	"context"
	"mime"
	"path"
	"regexp"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

const typingTimeout = 6 * time.Second

// unsupportedType is the event a message of a content type this bridge
// does not read becomes, such as a wave, a knock, a poll or a block: the
// program stores that something arrived and nothing of it.
var unsupportedType = event.Type{Type: "com.roam.unsupported", Class: event.MessageEventType}

// mentionMarkup is how Roam writes a mention inside a message's text:
// <!<@user@@example.com|||Display Name>!>, a group's with & or ^ and its
// address ID, and everyone's as <!<%*|||all>!>. The text keeps "@Name".
var mentionMarkup = regexp.MustCompile(`<!<[@&^%][^|>]*\|\|\|([^>]*)>!>`)

func plainText(s string) string {
	return mentionMarkup.ReplaceAllString(s, "@$1")
}

// convertMessage turns one of Roam's messages into bridgev2's parts: the
// text first (part ""), then each attached file (part "item-<id>").
func (c *RoamClient) convertMessage(ctx context.Context, portal *bridgev2.Portal, _ bridgev2.MatrixAPI, m roam.Message) (*bridgev2.ConvertedMessage, error) {
	meta := func() *MessageMetadata {
		return &MessageMetadata{Timestamp: m.Timestamp, ThreadTimestamp: m.ThreadTimestamp, Version: m.Version}
	}
	out := &bridgev2.ConvertedMessage{}
	if m.ThreadTimestamp != 0 && m.ThreadTimestamp != m.Timestamp {
		root := c.messageAt(ctx, m.ChatID, m.ThreadTimestamp)
		if root == "" {
			root = c.rootFromRoam(ctx, m.ChatID, m.ThreadTimestamp)
		}
		if root != "" {
			out.ThreadRoot = &root
		}
	}
	mentions := c.mentions(ctx, m)
	switch m.Content.ContentType {
	case roam.ContentText, roam.ContentEmoji:
		body := plainText(m.Content.Text)
		if body != "" || len(m.Content.Items) == 0 {
			out.Parts = append(out.Parts, &bridgev2.ConvertedMessagePart{
				Type: event.EventMessage, DBMetadata: meta(),
				Content: &event.MessageEventContent{MsgType: event.MsgText, Body: body},
			})
		}
		for _, it := range m.Content.Items {
			out.Parts = append(out.Parts, c.itemPart(ctx, it, meta()))
		}
	case roam.ContentItem:
		out.Parts = append(out.Parts, c.itemPart(ctx, roam.ItemRef{ItemID: m.Content.ItemID, ItemType: m.Content.ItemType, Dimensions: m.Content.Dimensions}, meta()))
		out.Parts[0].ID = ""
	case roam.ContentVoice:
		uri, _ := c.Main.br.Matrix.GenerateContentURI(ctx, mediaRef{Kind: mediaAsset, Login: c.login.ID, ID: m.Content.AssetID, Name: "voice"}.MediaID())
		out.Parts = append(out.Parts, &bridgev2.ConvertedMessagePart{
			Type: event.EventMessage, DBMetadata: meta(),
			Content: &event.MessageEventContent{
				MsgType: event.MsgAudio, Body: "voice", URL: uri,
				Info:         &event.FileInfo{Duration: int(m.Content.Duration)},
				MSC3245Voice: &event.MSC3245Voice{},
			},
		})
	default:
		out.Parts = append(out.Parts, &bridgev2.ConvertedMessagePart{
			Type: unsupportedType, DBMetadata: meta(),
			Content: &event.MessageEventContent{MsgType: event.MsgNotice},
		})
	}
	// Every part says whom the message mentions: the program keeps one
	// mark per message, and an edit sets it from each part it changes, so
	// a file's part must not clear what its caption says.
	for _, part := range out.Parts {
		part.Content.Mentions = mentions
	}
	c.remember(m.ChatID, m.Timestamp, MakeMessageID(m.MessageID))
	return out, nil
}

// rootFromRoam is the ID of a thread's first message that bridgev2 does
// not hold yet, as when a live reply comes before history brings in an
// older first message: Roam gives the page from its time on.
func (c *RoamClient) rootFromRoam(ctx context.Context, chatID string, ts int64) networkid.MessageID {
	resp, err := c.page(ctx, roam.GetChatMessagesRequest{ChatID: chatID, Direction: roam.DirectionOnOrAfter, Timestamp: ts})
	if err != nil {
		return ""
	}
	for _, m := range resp.Messages {
		if m.Timestamp == ts && m.MessageID != "" {
			id := MakeMessageID(m.MessageID)
			c.remember(chatID, ts, id)
			return id
		}
	}
	return ""
}

// itemPart is one attached file. Its name and type come from Roam's item,
// read once per item; the file itself stays at Roam until it is asked for.
func (c *RoamClient) itemPart(ctx context.Context, ref roam.ItemRef, meta *MessageMetadata) *bridgev2.ConvertedMessagePart {
	item := c.item(ctx, ref.ItemID)
	name := item.Name
	if name == "" {
		name = "file"
	}
	mimeType := mime.TypeByExtension(strings.ToLower(path.Ext(name)))
	msgType := event.MsgFile
	switch {
	case strings.HasPrefix(mimeType, "image/") || item.Data.LegacyItemType == "photo" || ref.ItemType == "photo":
		msgType = event.MsgImage
	case strings.HasPrefix(mimeType, "video/") || item.Data.LegacyItemType == "video":
		msgType = event.MsgVideo
	case strings.HasPrefix(mimeType, "audio/") || item.Data.LegacyItemType == "audio":
		msgType = event.MsgAudio
	}
	uri, _ := c.Main.br.Matrix.GenerateContentURI(ctx, mediaRef{Kind: mediaItem, Login: c.login.ID, ID: ref.ItemID}.MediaID())
	info := &event.FileInfo{MimeType: mimeType}
	dims := ref.Dimensions
	if dims == nil {
		dims = item.Data.Dimensions
	}
	if dims != nil {
		info.Width, info.Height = int(dims.Width), int(dims.Height)
	}
	return &bridgev2.ConvertedMessagePart{
		ID: networkid.PartID("item-" + ref.ItemID), Type: event.EventMessage, DBMetadata: meta,
		Content: &event.MessageEventContent{MsgType: msgType, Body: name, FileName: name, URL: uri, Info: info},
	}
}

// item is an item's details, from memory or one call to Roam. A failed
// call gives an item with no name, and the file still downloads.
func (c *RoamClient) item(ctx context.Context, itemID string) roam.Item {
	c.mu.Lock()
	it, ok := c.items[itemID]
	c.mu.Unlock()
	if ok {
		return it
	}
	c.prefetchItems(ctx, []string{itemID})
	c.mu.Lock()
	it = c.items[itemID]
	c.mu.Unlock()
	return it
}

// prefetchItems reads every item a page of messages names in one call.
func (c *RoamClient) prefetchItems(ctx context.Context, ids []string) {
	c.mu.Lock()
	var want []string
	for _, id := range ids {
		if _, ok := c.items[id]; !ok && id != "" {
			want = append(want, id)
		}
	}
	c.mu.Unlock()
	if len(want) == 0 {
		return
	}
	items, err := c.api().RequestItems(ctx, want)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, it := range items {
		c.items[it.ID] = it
	}
}

func itemIDs(msgs []roam.Message) []string {
	var out []string
	for _, m := range msgs {
		if m.Content.ItemID != "" {
			out = append(out, m.Content.ItemID)
		}
		for _, it := range m.Content.Items {
			out = append(out, it.ItemID)
		}
	}
	return out
}

// mentions says whom a message mentions, as Matrix mentions the program
// reads: the account's own address as its ghost, and the whole Chat for
// @all or a mention of the Chat's own group.
func (c *RoamClient) mentions(ctx context.Context, m roam.Message) *event.Mentions {
	out := &event.Mentions{Room: m.AllMention}
	for _, a := range m.MentionedAddressIDs {
		out.UserIDs = append(out.UserIDs, c.Main.br.Matrix.FormatGhostMXID(MakeUserID(a)))
	}
	if len(m.MentionedGroupIDs) > 0 {
		c.mu.Lock()
		chat := c.chats[m.ChatID]
		c.mu.Unlock()
		for _, g := range m.MentionedGroupIDs {
			for _, a := range chat.SortedAddressIDs {
				if roam.IsChannelType(chat.ChatType) && a == g {
					out.Room = true
				}
			}
		}
	}
	if !out.Room && len(out.UserIDs) == 0 {
		return &event.Mentions{}
	}
	return out
}

// convertEdit applies an edited message to the parts stored for it.
func (c *RoamClient) convertEdit(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, m roam.Message) (*bridgev2.ConvertedEdit, error) {
	if len(existing) == 0 {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}
	// Each edit adds 1 to the version. One older than a stored part, such
	// as a mailbox gap read after a later edit, changes nothing. One a part
	// already holds leaves that part as it is: bridgev2 saves the parts of
	// an edit that worked when another failed, and the same edit again
	// finishes the rest.
	version := func(part *database.Message) int {
		if meta, ok := part.Metadata.(*MessageMetadata); ok && meta != nil {
			return meta.Version
		}
		return 0
	}
	for _, part := range existing {
		if version(part) > m.Version {
			return nil, bridgev2.ErrIgnoringRemoteEvent
		}
	}
	conv, err := c.convertMessage(ctx, portal, intent, m)
	if err != nil || len(conv.Parts) == 0 {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}
	// A part in both is changed, a new one, such as a caption added to a
	// file, is added, and one the edit dropped is removed.
	edit := &bridgev2.ConvertedEdit{}
	have := make(map[networkid.PartID]*database.Message, len(existing))
	for _, part := range existing {
		have[part.PartID] = part
	}
	kept := make(map[networkid.PartID]bool, len(conv.Parts))
	for _, np := range conv.Parts {
		kept[np.ID] = true
		part, ok := have[np.ID]
		if !ok {
			if edit.AddedParts == nil {
				edit.AddedParts = &bridgev2.ConvertedMessage{ThreadRoot: conv.ThreadRoot}
			}
			edit.AddedParts.Parts = append(edit.AddedParts.Parts, np)
			continue
		}
		if version(part) == m.Version {
			continue
		}
		if meta, ok := part.Metadata.(*MessageMetadata); ok && meta != nil {
			meta.Version = m.Version
		}
		edit.ModifiedParts = append(edit.ModifiedParts, &bridgev2.ConvertedEditPart{
			Part: part, Type: np.Type, Content: np.Content, NewMentions: np.Content.Mentions,
		})
	}
	for _, part := range existing {
		if !kept[part.PartID] {
			edit.DeletedParts = append(edit.DeletedParts, part)
		}
	}
	if len(edit.ModifiedParts) == 0 && edit.AddedParts == nil && len(edit.DeletedParts) == 0 {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}
	return edit, nil
}
