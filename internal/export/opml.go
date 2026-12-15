package export

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// OPMLTitle is the OPML document's head title, as the phone writes it.
const OPMLTitle = "NotTennaPod Subscriptions"

// MaxOffsetMinutes bounds the browser's UTC offset (±14 hours).
const MaxOffsetMinutes = 14 * 60

var months = [...]string{"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}

// local is the export's start time in the browser's fixed offset, to the
// second it started in.
func local(exportTime int64, offsetMinutes int) time.Time {
	secs := exportTime / 1000
	if exportTime%1000 < 0 {
		secs-- // floor
	}
	return time.Unix(secs, 0).In(time.FixedZone("", offsetMinutes*60))
}

// Kinds of export.
const (
	KindDatabase = "android_db"
	KindOPML     = "opml"
)

// FileName is the phone's file name for a kind, dated yyyy-MM-dd at the
// export's start in the browser's offset.
func FileName(kind string, exportTime int64, offsetMinutes int) string {
	d := local(exportTime, offsetMinutes).Format("2006-01-02")
	if kind == KindDatabase {
		return "NotTennaPodBackup-" + d + ".db"
	}
	return "nottennapod-feeds-" + d + ".opml"
}

// DateCreated is Android's OpmlWriter date (`dd MMM yy HH:mm:ss Z`, Locale.US)
// in the browser's offset.
func DateCreated(exportTime int64, offsetMinutes int) string {
	t := local(exportTime, offsetMinutes)
	sign := '+'
	a := offsetMinutes
	if a < 0 {
		sign, a = '-', -a
	}
	return fmt.Sprintf("%02d %s %02d %02d:%02d:%02d %c%02d%02d", t.Day(), months[t.Month()-1], t.Year()%100, t.Hour(), t.Minute(),
		t.Second(), sign, a/60, a%60)
}

func validXMLChar(r rune) bool {
	return r == 0x9 || r == 0xA || r == 0xD || (r >= 0x20 && r <= 0xD7FF) || (r >= 0xE000 && r <= 0xFFFD) ||
		(r >= 0x10000 && r <= 0x10FFFF)
}

var attrEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "\t", "&#9;", "\n", "&#10;",
	"\r", "&#13;")

// xmlAttribute escapes an attribute value as the phone does; a character
// XML 1.0 cannot carry fails the export.
func xmlAttribute(s string) (string, error) {
	for _, r := range s {
		if !validXMLChar(r) {
			return "", fail(ReasonXMLCharacter, "U+%04X", r)
		}
	}
	return attrEscaper.Replace(s), nil
}

// nocaseKey is SQLite's NOCASE: ASCII A–Z folded, then UTF-8 bytes.
func nocaseKey(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}

// OPML is the OPML document of the subscribed podcasts (PROTOCOL §11.7):
// the phone's document, byte for byte.
func OPML(ctx context.Context, src Source, exportTime int64, offsetMinutes int) ([]byte, error) {
	doc, _, err := opmlDocument(ctx, src, exportTime, offsetMinutes)
	return doc, err
}

// opmlDocument is the OPML document and how many podcasts it lists.
func opmlDocument(ctx context.Context, src Source, exportTime int64, offsetMinutes int) ([]byte, int, error) {
	all, err := src.Podcasts(ctx)
	if err != nil {
		return nil, 0, err
	}
	shown := ShownPodcasts(all)
	type outline struct {
		p      Podcast
		title  *string
		feedID int
	}
	var subscribed []outline
	for i, p := range shown {
		if p.Records.member("subscription", "state") == "subscribed" {
			subscribed = append(subscribed, outline{p, strPtr(p.Records.member("metadata", "title")), i + 1})
		}
	}
	sort.SliceStable(subscribed, func(i, j int) bool {
		a, b := subscribed[i], subscribed[j]
		if (a.title == nil) != (b.title == nil) {
			return a.title == nil
		}
		if a.title != nil {
			if ka, kb := nocaseKey(*a.title), nocaseKey(*b.title); ka != kb {
				return ka < kb
			}
		}
		return a.feedID < b.feedID
	})
	lines := []string{`<?xml version="1.0" encoding="UTF-8" standalone="no"?>`, `<opml version="2.0">`, "  <head>",
		"    <title>" + OPMLTitle + "</title>", "    <dateCreated>" + DateCreated(exportTime, offsetMinutes) + "</dateCreated>",
		"  </head>"}
	var outlines []string
	for _, o := range subscribed {
		url := strPtr(o.p.Records.member("identity", "refresh_url"))
		if url == nil {
			return nil, 0, fail(ReasonMissingSource, "a subscribed podcast has no feed address")
		}
		text := *url
		if o.title != nil && *o.title != "" {
			text = *o.title // getHumanReadableIdentifier
		}
		type attr struct{ k, v string }
		attrs := []attr{{"text", text}, {"title", text}}
		if t := strPtr(o.p.Records.member("metadata", "type")); t != nil {
			attrs = append(attrs, attr{"type", *t})
		}
		attrs = append(attrs, attr{"xmlUrl", *url})
		if l := strPtr(o.p.Records.member("metadata", "link")); l != nil {
			attrs = append(attrs, attr{"htmlUrl", *l})
		}
		parts := make([]string, len(attrs))
		for i, a := range attrs {
			v, err := xmlAttribute(a.v)
			if err != nil {
				return nil, 0, err
			}
			parts[i] = a.k + `="` + v + `"`
		}
		outlines = append(outlines, "    <outline "+strings.Join(parts, " ")+" />")
	}
	if len(outlines) > 0 {
		lines = append(lines, "  <body>")
		lines = append(lines, outlines...)
		lines = append(lines, "  </body>")
	} else {
		lines = append(lines, "  <body />")
	}
	lines = append(lines, "</opml>")
	return []byte(strings.Join(lines, "\n")), len(outlines), nil
}
