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
// "Tagging is not currently supported in DynamoDB Local."). The messages
// below are therefore not verified against an oracle.

// tableFromARN returns the table name of a table ARN of this deployment.
func (c *Catalog) tableFromARN(arn *string) (string, error) {
	if arn == nil || *arn == "" {
		return "", validation("1 validation error detected: Value null at 'resourceArn' failed to satisfy constraint: Member must not be null")
	}
	prefix := "arn:aws:dynamodb:" + c.cfg.Region + ":" + c.cfg.Account + ":table/"
	name, ok := strings.CutPrefix(*arn, prefix)
	if !ok || !ValidTableName(name) {
		return "", validation("Invalid TableArn: Invalid ResourceArn provided as input " + *arn)
	}
	return name, nil
}

func arnNotFound(arn string) error {
	return protocol.NewResourceNotFoundException("Requested resource not found: ResourcArn: " + arn + " not found")
}

// TagResource adds or replaces tags of a table.
func (c *Catalog) TagResource(ctx context.Context, in *api.TagResourceInput) (*api.TagResourceOutput, error) {
	name, err := c.tableFromARN(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	tags, err := parseTags(in.Tags)
	if err != nil {
		return nil, err
	}
	if len(tags) == 0 {
		return nil, validation("1 validation error detected: Value null at 'tags' failed to satisfy constraint: Member must not be null")
	}
	t0, err := c.tagTarget(ctx, name, *in.ResourceArn)
	if err != nil {
		return nil, err
	}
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
				return protocol.NewLimitExceededException("The number of tags exceeds the limit of 50 for the resource")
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
	name, err := c.tableFromARN(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	if in.TagKeys == nil {
		return nil, validation("1 validation error detected: Value null at 'tagKeys' failed to satisfy constraint: Member must not be null")
	}
	drop := map[string]bool{}
	for _, k := range in.TagKeys {
		drop[k] = true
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
	name, err := c.tableFromARN(in.ResourceArn)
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
