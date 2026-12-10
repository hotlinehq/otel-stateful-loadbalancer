package statefulloadbalancingexporter

import (
	"errors"
	"fmt"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pprofile"
)

// errOutsideTable refuses a profile that points past its batch's table.
var errOutsideTable = errors.New("a profile points outside its batch's table")

// tableCopier copies a part's profiles' entries from their batch's table
// into the part's own table (docs/decisions/exporter.md, decision 13). It
// follows only what a profile points to, and copies each entry once, so a
// part's table holds nothing of another owner's profiles. Index 0 means
// "none" in every list, in both tables.
type tableCopier struct {
	from, to                                                         pprofile.ProfilesDictionary
	texts, attributes, stacks, locations, mappings, functions, links copiedList
	// err is the first index found outside the batch's table. The copy
	// goes on with "none" in its place, and the caller drops the batch.
	err error
}

// copiedList maps one list's indexes in the batch's table to the part's.
type copiedList struct {
	// next is the index the next copied entry gets: the part's list starts
	// with its empty entry.
	next int32
	to   map[int32]int32
}

func newTableCopier(from, to pprofile.ProfilesDictionary) *tableCopier {
	fresh := func() copiedList { return copiedList{next: 1, to: map[int32]int32{}} }
	return &tableCopier{
		from: from, to: to,
		texts: fresh(), attributes: fresh(), stacks: fresh(), locations: fresh(),
		mappings: fresh(), functions: fresh(), links: fresh(),
	}
}

// index gives the part's index for the batch's index into list, a list of
// size entries, copying the entry with add the first time.
func (c *tableCopier) index(list *copiedList, index int32, size int, add func(from int)) int32 {
	if index == 0 {
		return 0
	}
	if index < 0 || int(index) >= size {
		if c.err == nil {
			c.err = fmt.Errorf("%w: index %d of %d", errOutsideTable, index, size)
		}
		return 0
	}
	if to, ok := list.to[index]; ok {
		return to
	}
	// Reserve the index first: add copies the entries it points to, which
	// may add to other lists, never to this one.
	to := list.next
	list.next++
	list.to[index] = to
	add(int(index))
	return to
}

// profile points a profile copiedList from the batch at the part's table, and
// gives the first index found outside the batch's table.
func (c *tableCopier) profile(profile pprofile.Profile) error {
	c.valueType(profile.SampleType())
	c.valueType(profile.PeriodType())
	c.attributeList(profile.AttributeIndices())
	for _, sample := range profile.Samples().All() {
		sample.SetStackIndex(c.stack(sample.StackIndex()))
		sample.SetLinkIndex(c.link(sample.LinkIndex()))
		c.attributeList(sample.AttributeIndices())
	}
	return c.err
}

func (c *tableCopier) valueType(valueType pprofile.ValueType) {
	valueType.SetTypeStrindex(c.text(valueType.TypeStrindex()))
	valueType.SetUnitStrindex(c.text(valueType.UnitStrindex()))
}

func (c *tableCopier) attributeList(indexes pcommon.Int32Slice) {
	for i, index := range indexes.All() {
		indexes.SetAt(i, c.attribute(index))
	}
}

func (c *tableCopier) text(index int32) int32 {
	return c.index(&c.texts, index, c.from.StringTable().Len(), func(from int) {
		c.to.StringTable().Append(c.from.StringTable().At(from))
	})
}

func (c *tableCopier) attribute(index int32) int32 {
	return c.index(&c.attributes, index, c.from.AttributeTable().Len(), func(from int) {
		to := c.to.AttributeTable().AppendEmpty()
		c.from.AttributeTable().At(from).CopyTo(to)
		to.SetKeyStrindex(c.text(to.KeyStrindex()))
		to.SetUnitStrindex(c.text(to.UnitStrindex()))
	})
}

func (c *tableCopier) link(index int32) int32 {
	return c.index(&c.links, index, c.from.LinkTable().Len(), func(from int) {
		c.from.LinkTable().At(from).CopyTo(c.to.LinkTable().AppendEmpty())
	})
}

func (c *tableCopier) stack(index int32) int32 {
	return c.index(&c.stacks, index, c.from.StackTable().Len(), func(from int) {
		to := c.to.StackTable().AppendEmpty()
		c.from.StackTable().At(from).CopyTo(to)
		locations := to.LocationIndices()
		for i, location := range locations.All() {
			locations.SetAt(i, c.location(location))
		}
	})
}

func (c *tableCopier) location(index int32) int32 {
	return c.index(&c.locations, index, c.from.LocationTable().Len(), func(from int) {
		to := c.to.LocationTable().AppendEmpty()
		c.from.LocationTable().At(from).CopyTo(to)
		to.SetMappingIndex(c.mapping(to.MappingIndex()))
		for _, line := range to.Lines().All() {
			line.SetFunctionIndex(c.function(line.FunctionIndex()))
		}
		c.attributeList(to.AttributeIndices())
	})
}

func (c *tableCopier) mapping(index int32) int32 {
	return c.index(&c.mappings, index, c.from.MappingTable().Len(), func(from int) {
		to := c.to.MappingTable().AppendEmpty()
		c.from.MappingTable().At(from).CopyTo(to)
		to.SetFilenameStrindex(c.text(to.FilenameStrindex()))
		c.attributeList(to.AttributeIndices())
	})
}

func (c *tableCopier) function(index int32) int32 {
	return c.index(&c.functions, index, c.from.FunctionTable().Len(), func(from int) {
		to := c.to.FunctionTable().AppendEmpty()
		c.from.FunctionTable().At(from).CopyTo(to)
		to.SetNameStrindex(c.text(to.NameStrindex()))
		to.SetSystemNameStrindex(c.text(to.SystemNameStrindex()))
		to.SetFilenameStrindex(c.text(to.FilenameStrindex()))
	})
}
