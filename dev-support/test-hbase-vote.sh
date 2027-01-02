#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -e -o pipefail
export LC_ALL=C

vote="$(cd "$(dirname "$0")" && pwd)/hbase-vote.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"

# Run the vote script offline with a small source archive and controlled GPG output.
mkdir bin project
export PATH="$PWD/bin:$PATH"
for tool in wget java mvn; do
    printf '#!/usr/bin/env bash\nexit 0\n' > "bin/$tool"
done
cat > bin/gpg <<'EOF'
#!/usr/bin/env bash
case "$1" in
    --import) exit 0 ;;
    --verify) [[ "$2" == "$3.asc" && -f "$2" ]] ;;
    --print-md) [[ "$2" == SHA512 ]] && cat "$3.gpg" && [[ ! -f "$3.fail" ]] ;;
    *) exit 1 ;;
esac
EOF
chmod +x bin/*

failures=0
check_vote() {
    local name=$1 checksum=$2 signature=${3:-ok} status=0 expected=0 output
    if [[ "$checksum" != ok || "$signature" != ok ]]; then
        expected=1
    fi
    output=$(bash "$vote" -s "https://example.invalid/$rc/" 2>&1) || status=$?
    if [[ $status != "$expected" || "$output" != *"Checksum : $checksum"* ||
          "$output" != *"Signature: $signature"* ]]; then
        echo "FAIL: $name (exit $status)"
        echo "$output"
        failures=$((failures + 1))
    else
        echo "PASS: $name"
    fi
}

# The 4.1.15RC0 checksum wraps after five groups. GnuPG 2.5.24 wraps after four.
rc=hbase-thirdparty-4.1.15RC0
src=hbase-thirdparty-4.1.15-src.tar.gz
mkdir "$rc"
tar -czf "$rc/$src" project
touch "$rc/$src.asc"
cat > "$rc/$src.sha512" <<EOF
$src: 582F7AE5 5E3AF7BE BF357D0A 6B7778B9 988EEBF9
                                    B1AB9620 7FE9BE03 49F339CB 313AAC1D F67EBF80
                                    72DA610C B9ED31AC 1C68F215 C875A605 2F26FD8E
                                    CF43EED4
EOF
cat > "$rc/$src.gpg" <<EOF
$src: 582F7AE5 5E3AF7BE BF357D0A 6B7778B9
                                    988EEBF9 B1AB9620 7FE9BE03 49F339CB
                                    313AAC1D F67EBF80 72DA610C B9ED31AC
                                    1C68F215 C875A605 2F26FD8E CF43EED4
EOF
check_vote "different GPG line wrapping" ok

rc=3.0.1RC0
src=hbase-3.0.1-src.tar.gz
bin=hbase-3.0.1-bin.tar.gz
mkdir "$rc"
check_vote "no release archives" failed failed
tar -czf "$rc/$src" project
touch "$rc/$src.asc"
digest=E9C48E652A38E91F70628F122457C067E9755D62B497B625F1EF14F8D3675360\
1A26C4E24FC1F523538C9D4CFAD993114728ADE59D72B10AD8BBE92E326AD212
echo "$src: $digest" > "$rc/$src.gpg"
cat > "$rc/$src.sha512" <<EOF
$src: E9C48E65 2A38E91F 70628F12 2457C067 E9755D62 B497B625
                        F1EF14F8 D3675360 1A26C4E2 4FC1F523 538C9D4C FAD99311
                        4728ADE5 9D72B10A D8BBE92E 326AD212
EOF
check_vote "multiline and single-line digests" ok
printf '%s:\r\n\t%s  \r\n' "$src" "$(echo "$digest" | tr A-F a-f)" > "$rc/$src.sha512"
check_vote "tabs, CRLF and lowercase hex" ok
rm "$rc/$src.sha512"
printf '%s: %s' "$src" "$digest" > "$rc/$src.sha"
check_vote "legacy .sha file without a trailing newline" ok
rm "$rc/$src.sha"

echo "$src: ${digest%?}3" > "$rc/$src.sha512"
check_vote "different digest" failed
echo "$src: ${digest%?}" > "$rc/$src.sha512"
check_vote "truncated digest" failed
echo "$src: ${digest}0" > "$rc/$src.sha512"
check_vote "extra hex digit" failed
echo "$src: $digest!" > "$rc/$src.sha512"
check_vote "unexpected punctuation" failed
echo "$src: ${digest%?}G" > "$rc/$src.sha512"
check_vote "non-hex digit" failed
cp "$rc/$src.sha512" "$rc/$src.gpg"
check_vote "identical malformed digests" failed
echo "$src: $digest" > "$rc/$src.gpg"
echo "$bin: $digest" > "$rc/$src.sha512"
check_vote "wrong filename" failed
: > "$rc/$src.sha512"
check_vote "empty checksum file" failed
rm "$rc/$src.sha512"
check_vote "missing checksum file" failed

cp "$rc/$src.gpg" "$rc/$src.sha512"
: > "$rc/$src.gpg"
check_vote "empty GPG output" failed
cp "$rc/$src.sha512" "$rc/$src.gpg"
touch "$rc/$src.fail"
check_vote "GPG fails after printing the digest" failed
rm "$rc/$src.fail" "$rc/$src.asc"
check_vote "bad signature with matching checksum" ok failed

touch "$rc/$src.asc" "$rc/$bin" "$rc/$bin.asc"
echo "$bin: $digest" > "$rc/$bin.gpg"
echo "$bin: ${digest%?}3" > "$rc/$bin.sha512"
check_vote "first checksum fails, last passes" failed
echo "$src: ${digest%?}3" > "$rc/$src.sha512"
check_vote "both checksums fail" failed
for file in "$bin" "$src"; do
    if ! grep -Fq "$file" "${rc}_verify_checksums"; then
        echo "FAIL: missing checksum diagnostic for $file"
        failures=$((failures + 1))
    fi
done
cp "$rc/$src.gpg" "$rc/$src.sha512"
cp "$rc/$bin.gpg" "$rc/$bin.sha512"
check_vote "all checksums match" ok
if [[ ! -f "${rc}_verify_checksums" || -s "${rc}_verify_checksums" ]]; then
    echo "FAIL: expected an empty checksum log after a successful run"
    failures=$((failures + 1))
fi

exit "$failures"
