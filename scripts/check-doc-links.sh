#!/usr/bin/env bash
# Fail on dead relative links in Markdown files and on examples missing from
# examples/README.md. External (http) links and anchors are not checked. Links
# inside fenced blocks and inline code spans are ignored; inline ](target) and
# reference-style [x]: target definitions are checked.
# Usage: scripts/check-doc-links.sh [repo-root]
set -euo pipefail
root="${1:-$(cd "$(dirname "$0")/.." && pwd)}"
cd "$root"
fail=0

# links <file>: one link target per line. Drops fenced blocks and inline code
# spans, then prints inline ](target) links and reference-style definitions.
links() {
  local text
  text="$(awk '/^[ \t]*(```|~~~)/{c=!c; next} !c' "$1" | sed -E 's/``([^`]|`[^`])*``//g; s/`+[^`]*`+//g')"
  { grep -oE '\]\([^)]+\)' <<<"$text" | sed -E 's/^\]\(//; s/\)$//' || true
    grep -E '^ {0,3}\[[^]^][^]]*\]:[ \t]*[^ \t]' <<<"$text" | sed -E 's/^ {0,3}\[[^]^][^]]*\]:[ \t]*//' || true
  }
}

# principles_check <readme> <principles-doc>: the names on the README
# "**Principles:**" line (up to ". See", split on " · ") and the "### <n>. <Name>"
# headings under "## The principles" must match in order, ignoring case. A
# missing line or section is a failure, so a reworded README cannot skip the check.
principles_check() {
  local readme="$1" doc="$2" line a b i n
  local -a rn dn
  line="$(grep -m1 '^\*\*Principles:\*\* ' "$readme" || true)"
  if [[ "$line" != *'. See '* ]]; then
    echo "principles: no \"**Principles:**\" line ending in \". See\" in $readme"
    return 1
  fi
  line="${line#'**Principles:** '}"
  line="${line%%. See *}"
  mapfile -t rn < <(sed 's/ · /\n/g' <<<"$line" | tr '[:upper:]' '[:lower:]')
  if ! grep -q '^## The principles$' "$doc"; then
    echo "principles: no \"## The principles\" section in $doc"
    return 1
  fi
  mapfile -t dn < <(awk '/^## /{s = ($0 == "## The principles")} s && /^### [0-9]+\. /{sub(/^### [0-9]+\. /, ""); print}' "$doc" | tr '[:upper:]' '[:lower:]')
  if [ "${#dn[@]}" -eq 0 ]; then
    echo "principles: no \"### <n>. <Name>\" headings under \"## The principles\" in $doc"
    return 1
  fi
  local bad=0
  n=${#rn[@]}; [ "${#dn[@]}" -gt "$n" ] && n=${#dn[@]}
  for ((i = 0; i < n; i++)); do
    a="${rn[i]:-}"; b="${dn[i]:-}"
    if [ -z "$a" ]; then
      echo "principles differ: README is missing entry $((i + 1)) \"$b\" that docs/principles.md has"; bad=1
    elif [ -z "$b" ]; then
      echo "principles differ: docs/principles.md is missing entry $((i + 1)) \"$a\" that README has"; bad=1
    elif [ "$a" != "$b" ]; then
      echo "principles differ: README \"$a\" vs docs/principles.md \"$b\""; bad=1
    fi
  done
  return "$bad"
}

# Self-test: a link in a code span (single or double backtick, even one holding
# a backtick) is ignored, reference definitions are found, footnote definitions
# ([^1]: text) are not links.
st="$(mktemp)"; pr="$(mktemp)"; pd="$(mktemp)"; pd2="$(mktemp)"
trap 'rm -f "$st" "$pr" "$pd" "$pd2"' EXIT
printf '%s\n' 'use `[x](code-span.md)` and [y](real.md)' 'use ``[a`b](nested.md)`` and [z](kept.md)' '' '[^1]: footnote text' '[ref]: ref-target.md "title"' >"$st"
[ "$(links "$st" | paste -sd, -)" = "real.md,kept.md,ref-target.md \"title\"" ] || { echo "FAIL: link extraction self-test"; exit 1; }

# Principles self-test: matching lists pass (a heading outside the section is
# ignored); one renamed name is reported and fails; a missing section fails.
printf '%s\n' '**Principles:** alpha · Beta · gamma. See [docs](docs/principles.md).' >"$pr"
printf '%s\n' '## The principles' '' '### 1. Alpha' '### 2. Beta' '### 3. Gamma' '' '## Next' '### 4. Not a principle' >"$pd"
printf '%s\n' '## The principles' '' '### 1. Alpha' '### 2. Delta' '### 3. Gamma' >"$pd2"
principles_check "$pr" "$pd" >/dev/null || { echo "FAIL: principles self-test (matching lists)"; exit 1; }
out="$(principles_check "$pr" "$pd2" || true)"
[ "$out" = 'principles differ: README "beta" vs docs/principles.md "delta"' ] || { echo "FAIL: principles self-test (renamed entry): $out"; exit 1; }
principles_check "$pr" "$pr" >/dev/null 2>&1 && { echo "FAIL: principles self-test (missing section passed)"; exit 1; }

while IFS= read -r -d '' f; do
  dir=$(dirname "$f")
  while IFS= read -r target; do
    t="${target%%#*}"
    t="${t%% *}"
    t="${t#<}"; t="${t%>}"
    case "$t" in
      ''|http://*|https://*|mailto:*|*://*) continue ;;
    esac
    if [[ "$t" == /* ]]; then path="$root$t"; else path="$dir/$t"; fi
    if [ ! -e "$path" ]; then
      echo "dead link: $f -> $target"
      fail=1
    fi
  done < <(links "$f")
done < <(find . \( -name node_modules -o -name vendor -o -name .git \) -prune -o -name '*.md' -type f -print0)

principles_check README.md docs/principles.md || fail=1

readme=examples/README.md
for p in examples/*.yaml examples/*/; do
  [ -e "$p" ] || continue
  name=$(basename "$p")
  [ "$name" = dev ] && continue
  [ -d "$p" ] && name="$name/"
  # Listed as a link target ](name) or a backticked `name`: not a substring of
  # another entry such as bar-foo.yaml.
  if ! grep -qF -e "]($name)" -e "\`$name\`" "$readme"; then
    echo "unlisted example: $p is not mentioned in $readme"
    fail=1
  fi
done

# Every docs/*.md page must be linked from docs/README.md, the index.
index=docs/README.md
for p in docs/*.md; do
  name=$(basename "$p")
  [ "$name" = README.md ] && continue
  esc=${name//./\\.}
  if ! grep -qE -- "\]\(${esc}(#[^)]*)?\)" "$index"; then
    echo "unlisted doc: $p is not linked from $index"
    fail=1
  fi
done

# The gateway Service listens on port 80, so docs must not write :8080 after
# it, and the release-derived name is <fullname>-gateway (not roundtable-gateway).
if grep -nE 'gateway\.roundtable\.svc:8080|roundtable-gateway\.roundtable\.svc' docs/*.md; then
  echo "gateway address: use http://\$FULLNAME-gateway.roundtable.svc with no port (docs/gateway.md#reaching-the-gateway)"
  fail=1
fi

[ "$fail" -eq 0 ] && echo "doc links OK"
exit "$fail"
