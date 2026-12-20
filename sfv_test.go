package resilient

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseSFList(t *testing.T) {
	items, ok := parseSFList(`tok/en:x;a=1;b, "s\"q";d=-1.25, :aGk=:, ?0;e=@1659578233, %"f%c3%bcr", (1 "two");p=*x, -015`)
	require.True(t, ok)
	require.Len(t, items, 7)

	require.Equal(t, sfToken, items[0].kind)
	require.Equal(t, "tok/en:x", items[0].str)
	a, _ := items[0].param("a")
	require.Equal(t, sfInteger, a.kind)
	require.EqualValues(t, 1, a.num)

	b, _ := items[0].param("b")
	require.Equal(t, sfBoolean, b.kind)
	require.True(t, b.flag)

	require.Equal(t, sfString, items[1].kind)
	require.Equal(t, `s"q`, items[1].str)
	d, _ := items[1].param("d")
	require.Equal(t, sfDecimal, d.kind)
	require.Equal(t, "-1.25", d.str)

	require.Equal(t, sfByteSequence, items[2].kind)
	require.Equal(t, "hi", items[2].str)

	require.Equal(t, sfBoolean, items[3].kind)
	require.False(t, items[3].flag)
	e, _ := items[3].param("e")
	require.Equal(t, sfDate, e.kind)
	require.EqualValues(t, 1659578233, e.num)

	require.Equal(t, sfDisplayString, items[4].kind)
	require.Equal(t, "für", items[4].str)

	require.Equal(t, sfInnerList, items[5].kind)
	require.Len(t, items[5].inner, 2)
	require.Equal(t, "two", items[5].inner[1].str)
	pv, _ := items[5].param("p")
	require.Equal(t, "*x", pv.str)

	require.EqualValues(t, -15, items[6].num)
}

func TestParseSFListDuplicateParameterKeepsLast(t *testing.T) {
	items, ok := parseSFList(`x;a=1;b=2;a=3`)
	require.True(t, ok)
	require.Len(t, items[0].params, 2)
	a, _ := items[0].param("a")
	require.EqualValues(t, 3, a.num)
}

func TestParseSFListEmpty(t *testing.T) {
	items, ok := parseSFList("   ")
	require.True(t, ok)
	require.Empty(t, items)
}

func TestParseSFListRejects(t *testing.T) {
	for _, v := range []string{
		`a,`,
		`a,,b`,
		`a b`,
		`"unterminated`,
		`"bad\escape"`,
		"\"tab\tinside\"",
		`a;B=1`,
		`a;=1`,
		`1234567890123456`,
		`1234567890123.5`,
		`1.2345`,
		`1.`,
		`-`,
		`:not base64!:`,
		`:aGk`,
		`?2`,
		`@1.5`,
		`%"bad%C3%BC"`,
		`%"bad%ff"`,
		`(a b`,
		`(a,b)`,
		`[x]`,
		"\ta",
	} {
		_, ok := parseSFList(v)
		require.False(t, ok, "%q", v)
	}
}

func TestParseSFDictionary(t *testing.T) {
	dict, ok := parseSFDictionary(`limit=100, remaining=50, reset=5.5, flag;p=1, remaining=49`)
	require.True(t, ok)
	require.EqualValues(t, 100, dict["limit"].num)
	require.EqualValues(t, 49, dict["remaining"].num)
	require.Equal(t, "5.5", dict["reset"].str)
	require.True(t, dict["flag"].flag)

	_, ok = parseSFDictionary(`"key"=1`)
	require.False(t, ok)
	_, ok = parseSFDictionary(`a=1,`)
	require.False(t, ok)
}

func TestParseSFByteSequenceWithoutPadding(t *testing.T) {
	for v, want := range map[string]string{`:YQ:`: "a", `:YWI:`: "ab", `:YQ==:`: "a", `::`: ""} {
		items, ok := parseSFList(v)
		require.True(t, ok, v)
		require.Equal(t, sfByteSequence, items[0].kind)
		require.Equal(t, want, items[0].str, v)
	}
}
