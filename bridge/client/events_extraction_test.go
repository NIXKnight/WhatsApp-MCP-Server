package client

import (
	"context"
	"reflect"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	waStore "go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

func TestExtractNativeMentionsCaptionsAndQuotes(t *testing.T) {
	t.Run("plain conversation does not scan @ text", func(t *testing.T) {
		msg := &waE2E.Message{Conversation: proto.String("hello @15551234567 and @Alice")}
		mentions, known, forwarded := extractNativeMentions(msg)
		if !known || forwarded || mentions == nil || len(mentions) != 0 {
			t.Fatalf("got mentions=%#v known=%v forwarded=%v, want empty non-nil known=true forwarded=false", mentions, known, forwarded)
		}
		if got := extractMessageText(msg); got != "hello @15551234567 and @Alice" {
			t.Fatalf("text = %q", got)
		}
	})

	t.Run("extended text normalizes AD-JIDs and deduplicates", func(t *testing.T) {
		msg := &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text: proto.String("ping @alice"),
				ContextInfo: &waE2E.ContextInfo{
					MentionedJID: []string{
						"15551112222:4@s.whatsapp.net",
						"9988776655:12@lid",
						"15551112222@s.whatsapp.net",
					},
					StanzaID:    proto.String("QUOTED_1"),
					Participant: proto.String("9988776655:7@lid"),
				},
			},
		}
		mentions, known, forwarded := extractNativeMentions(msg)
		want := []string{"15551112222@s.whatsapp.net", "9988776655@lid"}
		if !known || forwarded || !reflect.DeepEqual(mentions, want) {
			t.Fatalf("got mentions=%#v known=%v forwarded=%v, want %#v", mentions, known, forwarded, want)
		}
		stanzaID, part := extractQuoteInfo(msg)
		if stanzaID != "QUOTED_1" || part != "9988776655@lid" {
			t.Fatalf("quote = (%q, %q), want (QUOTED_1, 9988776655@lid)", stanzaID, part)
		}
	})

	t.Run("quoted message mentions are never copied to outer message", func(t *testing.T) {
		msg := &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text: proto.String("replying without mentioning anyone"),
				ContextInfo: &waE2E.ContextInfo{
					StanzaID:    proto.String("ORIG_1"),
					Participant: proto.String("15553334444@s.whatsapp.net"),
					QuotedMessage: &waE2E.Message{
						ExtendedTextMessage: &waE2E.ExtendedTextMessage{
							Text: proto.String("original @bot"),
							ContextInfo: &waE2E.ContextInfo{
								MentionedJID: []string{"15559990000@s.whatsapp.net"},
							},
						},
					},
				},
			},
		}
		mentions, known, forwarded := extractNativeMentions(msg)
		if !known || forwarded || mentions == nil || len(mentions) != 0 {
			t.Fatalf("quoted mention leaked: mentions=%#v known=%v forwarded=%v", mentions, known, forwarded)
		}
	})

	t.Run("forwarded messages suppress historical mentioned JIDs", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			ci   *waE2E.ContextInfo
		}{
			{
				name: "isForwarded true",
				ci: &waE2E.ContextInfo{
					IsForwarded:  proto.Bool(true),
					MentionedJID: []string{"15559990000@s.whatsapp.net"},
				},
			},
			{
				name: "forwardingScore > 0",
				ci: &waE2E.ContextInfo{
					ForwardingScore: proto.Uint32(2),
					MentionedJID:    []string{"15559990000@s.whatsapp.net"},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				msg := &waE2E.Message{
					ExtendedTextMessage: &waE2E.ExtendedTextMessage{
						Text:        proto.String("forwarded text"),
						ContextInfo: tc.ci,
					},
				}
				mentions, known, forwarded := extractNativeMentions(msg)
				if !known || !forwarded || mentions == nil || len(mentions) != 0 {
					t.Fatalf("forwarded mention was not suppressed: mentions=%#v known=%v forwarded=%v", mentions, known, forwarded)
				}
			})
		}
	})

	t.Run("nested wrapped media captions and mentions", func(t *testing.T) {
		docWrapped := &waE2E.Message{
			EphemeralMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{
					DocumentWithCaptionMessage: &waE2E.FutureProofMessage{
						Message: &waE2E.Message{
							DocumentMessage: &waE2E.DocumentMessage{
								Caption:  proto.String("quarterly report"),
								FileName: proto.String("q1.pdf"),
								ContextInfo: &waE2E.ContextInfo{
									MentionedJID: []string{"15550009999:2@s.whatsapp.net"},
									StanzaID:     proto.String("DOC_Q1"),
									Participant:  proto.String("15550008888:1@s.whatsapp.net"),
								},
							},
						},
					},
				},
			},
		}
		text, qid, qpart := extractTextContent(docWrapped)
		mentions, known, forwarded := extractNativeMentions(docWrapped)
		mediaType, filename, _, _, _, _, _ := extractMediaInfo(docWrapped)
		if text != "quarterly report" || qid != "DOC_Q1" || qpart != "15550008888@s.whatsapp.net" {
			t.Fatalf("doc extract = (%q, %q, %q)", text, qid, qpart)
		}
		if !known || forwarded || !reflect.DeepEqual(mentions, []string{"15550009999@s.whatsapp.net"}) {
			t.Fatalf("doc mentions = (%#v, %v, %v)", mentions, known, forwarded)
		}
		if mediaType != "document" || filename != "q1.pdf" {
			t.Fatalf("doc media = (%q, %q)", mediaType, filename)
		}

		imgMsg := &waE2E.Message{
			ViewOnceMessageV2: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{
					ImageMessage: &waE2E.ImageMessage{
						Caption: proto.String("photo caption"),
						ContextInfo: &waE2E.ContextInfo{
							MentionedJID: []string{"12345@lid"},
						},
					},
				},
			},
		}
		if got := extractMessageText(imgMsg); got != "photo caption" {
			t.Fatalf("image caption = %q", got)
		}
		imgMentions, imgKnown, _ := extractNativeMentions(imgMsg)
		if !imgKnown || !reflect.DeepEqual(imgMentions, []string{"12345@lid"}) {
			t.Fatalf("image mentions = (%#v, %v)", imgMentions, imgKnown)
		}

		ptvMsg := &waE2E.Message{
			PtvMessage: &waE2E.VideoMessage{
				Caption: proto.String("ptv caption"),
			},
		}
		if got := extractMessageText(ptvMsg); got != "ptv caption" {
			t.Fatalf("ptv caption = %q", got)
		}
	})

	t.Run("nil or unsupported message leaves mentions_known false", func(t *testing.T) {
		for _, msg := range []*waE2E.Message{nil, {}} {
			mentions, known, forwarded := extractNativeMentions(msg)
			if known || forwarded || mentions != nil {
				t.Fatalf("got (%#v, %v, %v), want (nil, false, false)", mentions, known, forwarded)
			}
		}
	})
}

func TestSelfIdentityAndVerifiedAliasResolution(t *testing.T) {
	phoneAD := types.JID{User: "15550001111", Device: 3, Server: types.DefaultUserServer}
	lidAD := types.JID{User: "900011112222", Device: 3, Server: types.HiddenUserServer}
	device := &waStore.Device{
		ID:  &phoneAD,
		LID: lidAD,
		Log: waLog.Noop,
	}
	wa := whatsmeow.NewClient(device, waLog.Noop)
	c := &Client{WA: wa}

	id := c.SelfIdentity()
	if id.AccountJID != "15550001111@s.whatsapp.net" ||
		id.PhoneJID != "15550001111@s.whatsapp.net" ||
		id.LIDJID != "900011112222@lid" {
		t.Fatalf("unexpected SelfIdentity: %+v", id)
	}
	wantAliases := []string{"15550001111@s.whatsapp.net", "900011112222@lid"}
	if !reflect.DeepEqual(id.Aliases, wantAliases) {
		t.Fatalf("aliases = %#v, want %#v", id.Aliases, wantAliases)
	}

	// Unknown external JID must remain unknown (EmptyJID).
	unknown := types.NewJID("15559998888", types.DefaultUserServer)
	if alt := c.ResolveAltJID(context.Background(), unknown); !alt.IsEmpty() {
		t.Fatalf("unknown JID unexpectedly resolved to %v", alt)
	}

	// Self verified mapping resolves symmetrically even with device suffix.
	if alt := c.ResolveAltJID(context.Background(), phoneAD); alt.String() != "900011112222@lid" {
		t.Fatalf("self PN alt = %v, want 900011112222@lid", alt)
	}
	if alt := c.ResolveAltJID(context.Background(), lidAD); alt.String() != "15550001111@s.whatsapp.net" {
		t.Fatalf("self LID alt = %v, want 15550001111@s.whatsapp.net", alt)
	}

	expanded := c.ExpandVerifiedAliases(context.Background(), []string{
		"15550001111:9@s.whatsapp.net",
		"15559998888:2@s.whatsapp.net",
		"120363000000000001@g.us",
	})
	wantExpanded := []string{
		"15550001111@s.whatsapp.net",
		"900011112222@lid",
		"15559998888@s.whatsapp.net",
		"120363000000000001@g.us",
	}
	if !reflect.DeepEqual(expanded, wantExpanded) {
		t.Fatalf("expanded = %#v, want %#v", expanded, wantExpanded)
	}
}
