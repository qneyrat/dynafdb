package catalog

import (
	"context"
	"sort"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Tagging follows the real service (DynamoDB Local does not implement it:
// "Tagging is not currently supported in DynamoDB Local."), as the ExtendDB
// suite measured it (tests/test_tag_validation.py, test_tag_check_order.py).
// Streams cannot be tagged here: a stream ARN goes through the service's
// checks and is then refused as a table ARN that is not one.

// tagARN is the ResourceArn of a tagging request.
type tagARN struct {
	arn string
	tableARN
	stream bool
}

func badTableARN(arn string) error {
	return validation("Invalid TableArn: Invalid ResourceArn provided as input " + arn)
}

// tagResource runs the checks of ResourceArn that come before those of the
// tags: the kind of resource, the account, then the rest of a stream ARN.
// table runs the others.
func (c *Catalog) tagResource(arn *string) (*tagARN, error) {
	if arn == nil {
		var cs protocol.Constraints
		cs.Null("resourceArn")
		return nil, cs.Err()
	}
	if !isARN(*arn) {
		return nil, protocol.NewAccessDeniedException(MsgAccessDenied)
	}
	switch {
	case strings.Contains(*arn, "/index/"):
		return nil, invalid("Invalid resource arn provided, only table or stream is accepted. Provided resource arn: " + *arn)
	case strings.Contains(*arn, "/export/"), strings.Contains(*arn, "/import/"), strings.Contains(*arn, "/backup/"):
		return nil, invalid("Provided Arn is not a DynamoDB resource arn: " + *arn)
	}
	r := &tagARN{arn: *arn, tableARN: parseTableARN(*arn)}
	if r.account != c.cfg.Account {
		return nil, protocol.NewAccessDeniedException(MsgAccessDenied)
	}
	if name, _, ok := strings.Cut(r.name, "/stream/"); ok {
		r.name, r.stream, r.shaped = name, true, true
		if !r.ours(c) {
			return nil, validation(MsgInvalidStreamARN)
		}
	}
	return r, nil
}

// MsgInvalidStreamARN refuses a stream ARN of another deployment, or that is
// none.
const MsgInvalidStreamARN = "Invalid StreamArn"

// ours reports whether the ARN is one of a table of this deployment.
func (a *tagARN) ours(c *Catalog) bool {
	return a.shaped && a.partition == "aws" && a.vendor == "dynamodb" && a.region == c.cfg.Region && a.kind == "table" && ValidTableName(a.name)
}

// table returns the name of the table to tag.
func (a *tagARN) table(c *Catalog) (string, error) {
	if a.stream || !a.ours(c) {
		return "", badTableARN(a.arn)
	}
	return a.name, nil
}

func arnNotFound(arn string) error {
	return protocol.NewResourceNotFoundException("Requested resource not found: ResourceArn: " + arn + " not found")
}

// TagResource adds or replaces tags of a table.
func (c *Catalog) TagResource(ctx context.Context, in *api.TagResourceInput) (*api.TagResourceOutput, error) {
	r, err := c.tagResource(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	if in.Tags == nil {
		var cs protocol.Constraints
		cs.Null("tags")
		return nil, cs.Err()
	}
	if err := checkTags(in.Tags); err != nil {
		return nil, err
	}
	if len(in.Tags) == 0 {
		return nil, invalid("Tags must not be empty") // wording not verified
	}
	name, err := r.table(c)
	if err != nil {
		return nil, err
	}
	t0, err := c.tagTarget(ctx, name, r.arn)
	if err != nil {
		return nil, err
	}
	if err := checkReservedTags(in.Tags); err != nil {
		return nil, err
	}
	tags := tagsOf(in.Tags)
	_, err = RunMarked(ctx, c, t0, func(tr fdb.Transaction) (struct{}, error) {
		return struct{}{}, c.mutateTags(tr, t0, *in.ResourceArn, func(t *Table) error {
			for _, nt := range tags {
				replaced := false
				for i := range t.Tags {
					if t.Tags[i].Key == nt.Key {
						t.Tags[i].Value, replaced = nt.Value, true
					}
				}
				if !replaced {
					t.Tags = append(t.Tags, nt)
				}
			}
			if len(t.Tags) > MaxTags {
				return validation(MsgTooManyTags)
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return &api.TagResourceOutput{}, nil
}

// UntagResource removes tags of a table (absent keys are ignored).
func (c *Catalog) UntagResource(ctx context.Context, in *api.UntagResourceInput) (*api.UntagResourceOutput, error) {
	r, err := c.tagResource(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	if in.TagKeys == nil {
		var cs protocol.Constraints
		cs.Null("tagKeys")
		return nil, cs.Err()
	}
	drop := map[string]bool{}
	for _, k := range in.TagKeys {
		if err := checkTagKey(k); err != nil {
			return nil, err
		}
		drop[k] = true
	}
	name, err := r.table(c)
	if err != nil {
		return nil, err
	}
	t0, err := c.tagTarget(ctx, name, *in.ResourceArn)
	if err != nil {
		return nil, err
	}
	_, err = RunMarked(ctx, c, t0, func(tr fdb.Transaction) (struct{}, error) {
		return struct{}{}, c.mutateTags(tr, t0, *in.ResourceArn, func(t *Table) error {
			out := t.Tags[:0]
			for _, tg := range t.Tags {
				if !drop[tg.Key] {
					out = append(out, tg)
				}
			}
			t.Tags = out
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return &api.UntagResourceOutput{}, nil
}

// tagTarget looks up the table of a tagging request (before its marked
// transaction).
func (c *Catalog) tagTarget(ctx context.Context, name, arn string) (*Table, error) {
	t, err := c.lookup(ctx, name)
	if err != nil {
		return nil, err
	}
	if t == nil || t.Status == StatusDeleting {
		return nil, arnNotFound(arn)
	}
	return t, nil
}

func (c *Catalog) mutateTags(tr fdb.Transaction, t0 *Table, arn string, fn func(t *Table) error) error {
	cur, err := c.ReadForUpdate(tr, t0.Name)
	if err != nil {
		return err
	}
	if cur == nil || cur.Status == StatusDeleting || cur.ID != t0.ID {
		return arnNotFound(arn)
	}
	t := cur.Clone()
	if err := fn(t); err != nil {
		return err
	}
	return c.Save(tr, t)
}

// ListTagsOfResource lists the tags of a table, sorted by key, in one page.
func (c *Catalog) ListTagsOfResource(ctx context.Context, in *api.ListTagsOfResourceInput) (*api.ListTagsOfResourceOutput, error) {
	r, err := c.tagResource(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	name, err := r.table(c)
	if err != nil {
		return nil, err
	}
	t, err := fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (*Table, error) { return c.Lookup(tr, name) })
	if err != nil {
		return nil, err
	}
	if t == nil || t.Status == StatusDeleting {
		return nil, arnNotFound(*in.ResourceArn)
	}
	tags := append([]Tag(nil), t.Tags...)
	sort.Slice(tags, func(i, j int) bool { return tags[i].Key < tags[j].Key })
	out := &api.ListTagsOfResourceOutput{Tags: []api.Tag{}}
	for _, tg := range tags {
		out.Tags = append(out.Tags, api.Tag{Key: api.Ptr(tg.Key), Value: api.Ptr(tg.Value)})
	}
	return out, nil
}
