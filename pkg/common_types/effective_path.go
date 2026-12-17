package commontypes

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// SegmentType is the AS_PATH segment type as encoded on the wire (RFC 4271, RFC 5065).
type SegmentType uint8

const (
	SegmentTypeSet            SegmentType = 1
	SegmentTypeSequence       SegmentType = 2
	SegmentTypeConfedSequence SegmentType = 3
	SegmentTypeConfedSet      SegmentType = 4
)

// ASTrans is the placeholder ASN a 2-byte speaker uses for a 4-byte ASN (RFC 6793).
const ASTrans uint32 = 23456

func (t SegmentType) String() string {
	switch t {
	case SegmentTypeSet:
		return "AS_SET"
	case SegmentTypeSequence:
		return "AS_SEQUENCE"
	case SegmentTypeConfedSequence:
		return "AS_CONFED_SEQUENCE"
	case SegmentTypeConfedSet:
		return "AS_CONFED_SET"
	default:
		return fmt.Sprintf("UNKNOWN_SEGMENT_TYPE_%d", uint8(t))
	}
}

type Seg struct {
	Type SegmentType
	ASNs []uint32
}

// ASPath is the effective AS path ordered from the neighbor (leftmost) to the origin (rightmost).
type ASPath []Seg

// PathFlags describes properties of an effective path that validators may need to act on.
type PathFlags uint16

const (
	// PathFlatFallback means the route carried no segments and the path was rebuilt from the flat
	// AS path as a single AS_SEQUENCE, so set and confederation structure is unknown.
	PathFlatFallback PathFlags = 1 << iota
	PathHasSet
	PathHasConfed
	// PathAS4Merged means AS_TRANS entries were replaced using AS4_PATH.
	PathAS4Merged
	// PathUnresolvedASTrans means AS_TRANS is still present, so some ASNs are unknown.
	PathUnresolvedASTrans
	// PathNoExternalAS means the path is non-empty but holds only confederation segments.
	PathNoExternalAS
	// PathOriginMismatch means RouteToInspect.OriginAS differs from the path's origin.
	PathOriginMismatch
	// PathPeerMismatch means RouteToInspect.PeerASN differs from the path's neighbor AS.
	PathPeerMismatch
)

func (f PathFlags) Has(flag PathFlags) bool {
	return f&flag != 0
}

type OriginKind uint8

const (
	// OriginUnknown means the path does not identify an origin kind, as with an empty path.
	OriginUnknown OriginKind = iota
	// OriginASN means the path ends with an AS_SEQUENCE and the returned ASN is the origin.
	OriginASN
	// OriginASSet means the path ends with an AS_SET, which has no single origin (RFC 6811).
	OriginASSet
	// OriginASConfed means the path ends with a confederation segment; ROV uses the local ASN.
	OriginASConfed
)

// BuildEffectivePath builds a single normalized AS path from the AS path attributes of the route.
// The segments are the source of truth. The flat AS path is used only when segments are absent,
// and OriginAS and PeerASN are used only for consistency checks reported through the flags.
// The returned path never aliases the route's slices.
func BuildEffectivePath(r *RouteToInspect) (ASPath, PathFlags, error) {
	if r == nil {
		return nil, 0, ErrRouteNil
	}
	var flags PathFlags
	var path ASPath
	var err error
	switch {
	case len(r.ASPathSegments) > 0:
		segs := make(ASPath, 0, len(r.ASPathSegments))
		for _, s := range r.ASPathSegments {
			segs = append(segs, Seg{Type: SegmentType(s.Type), ASNs: s.ASNs})
		}
		path, err = sanitize(segs)
	case len(r.ASPath) > 0:
		flags |= PathFlatFallback
		path, err = sanitize(ASPath{{Type: SegmentTypeSequence, ASNs: r.ASPath}})
	}
	if err != nil {
		return nil, 0, err
	}
	if len(path) == 0 {
		return ASPath{}, flags, nil
	}

	seenExternal := false
	for _, s := range path {
		switch s.Type {
		case SegmentTypeSet:
			flags |= PathHasSet
		case SegmentTypeConfedSequence, SegmentTypeConfedSet:
			flags |= PathHasConfed
			continue
		}
		seenExternal = true
	}
	if !seenExternal {
		flags |= PathNoExternalAS
	}

	if mergeAS4Path(path, r.AS4Path) {
		flags |= PathAS4Merged
	}
	if containsASTrans(path) {
		flags |= PathUnresolvedASTrans
	}
	path = mergeAdjacentSequences(path)

	if asn, kind := path.Origin(); kind == OriginASN && r.OriginAS != 0 && r.OriginAS != asn {
		flags |= PathOriginMismatch
	}
	if asn, ok := path.Neighbor(); ok && r.PeerASN != 0 && r.PeerASN != asn {
		flags |= PathPeerMismatch
	}

	return path, flags, nil
}

// sanitize deep-copies the segments, dropping empty ones and rejecting malformed ones.
func sanitize(in ASPath) (ASPath, error) {
	out := make(ASPath, 0, len(in))
	for i, s := range in {
		switch s.Type {
		case SegmentTypeSet, SegmentTypeSequence, SegmentTypeConfedSequence, SegmentTypeConfedSet:
		default:
			return nil, fmt.Errorf("%w: type %d in segment %d", ErrASPathInvalidSegmentType, s.Type, i)
		}
		if len(s.ASNs) == 0 {
			continue
		}
		if slices.Contains(s.ASNs, 0) {
			return nil, fmt.Errorf("%w: segment %d", ErrASPathZeroASN, i)
		}
		out = append(out, Seg{Type: s.Type, ASNs: slices.Clone(s.ASNs)})
	}

	return out, nil
}

// mergeAS4Path applies RFC 6793 section 4.2.3: retain the leading AS_PATH portion and
// replace its aligned suffix with AS4_PATH. AS4_PATH is ignored when it is longer than
// AS_PATH, when AS_PATH has no AS_TRANS, or when the suffix cannot be aligned with
// AS_SEQUENCE entries. Because this decoder exposes AS4_PATH as a flat ASN list, a
// suffix crossing an AS_SET cannot be reconstructed safely and is left unresolved.
// It reports whether a suffix was reconstructed. The path is modified in place.
func mergeAS4Path(path ASPath, as4 []uint32) bool {
	if len(as4) == 0 || !containsASTrans(path) || slices.Contains(as4, 0) || len(as4) > path.Length() {
		return false
	}
	type pos struct{ seg, asn int }
	tail := make([]pos, 0, len(as4))
collect:
	for i := len(path) - 1; i >= 0 && len(tail) < len(as4); i-- {
		switch path[i].Type {
		case SegmentTypeSequence:
			for j := len(path[i].ASNs) - 1; j >= 0 && len(tail) < len(as4); j-- {
				tail = append(tail, pos{i, j})
			}
		case SegmentTypeSet:
			// The alignment is ambiguous across a set.
			break collect
		}
	}
	if len(tail) != len(as4) {
		return false
	}
	for k, p := range tail {
		path[p.seg].ASNs[p.asn] = as4[len(as4)-1-k]
	}

	return true
}

func containsASTrans(path ASPath) bool {
	for _, s := range path {
		if s.Type != SegmentTypeConfedSequence && s.Type != SegmentTypeConfedSet && slices.Contains(s.ASNs, ASTrans) {
			return true
		}
	}

	return false
}

// mergeAdjacentSequences joins neighboring AS_SEQUENCE (or neighboring AS_CONFED_SEQUENCE) segments,
// which are produced when a long path is split into 255-ASN chunks. Sets are never merged.
func mergeAdjacentSequences(path ASPath) ASPath {
	out := make(ASPath, 0, len(path))
	for _, s := range path {
		last := len(out) - 1
		if last >= 0 && out[last].Type == s.Type && (s.Type == SegmentTypeSequence || s.Type == SegmentTypeConfedSequence) {
			out[last].ASNs = append(out[last].ASNs, s.ASNs...)
			continue
		}
		out = append(out, s)
	}

	return out
}

// Length returns the AS path length used for best path selection (RFC 4271, RFC 5065):
// an AS_SEQUENCE counts every ASN, an AS_SET counts as one, confederation segments count as zero.
func (p ASPath) Length() int {
	n := 0
	for _, s := range p {
		switch s.Type {
		case SegmentTypeSequence:
			n += len(s.ASNs)
		case SegmentTypeSet:
			n++
		}
	}

	return n
}

// Origin identifies the origin form at the end of the path. For a final confederation segment,
// the ASN is zero because ROV must use the local speaker ASN instead.
func (p ASPath) Origin() (uint32, OriginKind) {
	if len(p) == 0 {
		return 0, OriginUnknown
	}
	last := p[len(p)-1]
	if len(last.ASNs) == 0 {
		return 0, OriginUnknown
	}
	switch last.Type {
	case SegmentTypeSequence:
		return last.ASNs[len(last.ASNs)-1], OriginASN
	case SegmentTypeSet:
		return 0, OriginASSet
	case SegmentTypeConfedSequence, SegmentTypeConfedSet:
		return 0, OriginASConfed
	default:
		return 0, OriginUnknown
	}
}

// Neighbor returns the leftmost ASN of the first non-confederation segment, which is the AS
// the route was received from. It reports false when that segment is an AS_SET or there is none.
func (p ASPath) Neighbor() (uint32, bool) {
	for _, s := range p {
		switch s.Type {
		case SegmentTypeConfedSequence, SegmentTypeConfedSet:
			continue
		case SegmentTypeSequence:
			if len(s.ASNs) > 0 {
				return s.ASNs[0], true
			}
		}
		return 0, false
	}

	return 0, false
}

// StripConfederations returns a copy of the path without confederation segments.
// Confederation ASNs are internal to the confederation and are not inter-AS hops.
func (p ASPath) StripConfederations() ASPath {
	out := make(ASPath, 0, len(p))
	for _, s := range p {
		if s.Type == SegmentTypeConfedSequence || s.Type == SegmentTypeConfedSet {
			continue
		}
		out = append(out, Seg{Type: s.Type, ASNs: slices.Clone(s.ASNs)})
	}

	return out
}

// Collapsed returns the ASNs in path order, neighbor first, with consecutive duplicates (prepends) removed.
// It fails when the path holds anything other than AS_SEQUENCE segments.
func (p ASPath) Collapsed() ([]uint32, error) {
	var out []uint32
	for i, s := range p {
		if s.Type != SegmentTypeSequence {
			return nil, fmt.Errorf("%w: segment %d has type %d", ErrASPathNotSequence, i, s.Type)
		}
		for _, asn := range s.ASNs {
			if len(out) > 0 && out[len(out)-1] == asn {
				continue
			}
			out = append(out, asn)
		}
	}

	return out, nil
}

// ASNs returns every ASN of the path in order, whatever the segment type.
func (p ASPath) ASNs() []uint32 {
	var out []uint32
	for _, s := range p {
		out = append(out, s.ASNs...)
	}

	return out
}

// String renders the segment as TYPE(asn, asn, ...).
func (s Seg) String() string {
	var b strings.Builder
	b.WriteString(s.Type.String())
	b.WriteByte('(')
	for i, asn := range s.ASNs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.FormatUint(uint64(asn), 10))
	}
	b.WriteByte(')')

	return b.String()
}

// String renders the path from the neighbor to the origin, one segment after another.
func (p ASPath) String() string {
	parts := make([]string, len(p))
	for i, s := range p {
		parts[i] = s.String()
	}

	return strings.Join(parts, " ")
}
