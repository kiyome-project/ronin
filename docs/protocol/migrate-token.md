# Migrate token

Status: from Nomad v1.6.5, written 2027-01-02 (OQ-04). Nomad 2.0.7 makes the token in the same way (§5).

Signed off 2027-01-02 (the "Reviewer" of `docs/spec/02-clean-room.md` §2) by a second agent: vectors and the recorded tokens computed again.

A group with `ephemeral_disk { migrate = true }` takes its data along when it moves to another node. The server gives the new node a token for the old allocation, in `MigrateTokens` of the answer to `Node.GetClientAllocs`.

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `github.com/hashicorp/nomad`, tag v1.6.5 (commit `a7cfff372cd52b02232a02bd3ffb5e5d35f88a0f`): `nomad/structs/funcs.go`, `nomad/node_endpoint.go`, `nomad/structs/structs.go`, `client/client.go` | MPL-2.0 (the tag's `LICENSE`, checked 2027-01-02) | §1 to §3 |
| `rpc.md`, "An allocation whose data moves", and `fixtures/wire/rpc/nomad-2.0.7/allocs.json` | observed | §5 |
| Python's `hashlib` and `base64`, OpenSSL 3 | own computation | §4 |

## 1. How it is made

The token is a keyed BLAKE2b-512 hash (RFC 7693) in base64:

| Part | Value |
|---|---|
| Key | The `SecretID` of the node that has the **old** allocation |
| Message | The ID of the **old** allocation, nothing else |
| Hash | BLAKE2b with its own key parameter (not HMAC), 64 bytes of output, no salt, no personalisation |
| Output | The 64 bytes in URL-safe base64 (`-` and `_`, RFC 4648 §5) **with** padding: always 88 characters, the last two `==` |

- Key and message are the UTF-8 bytes of the strings as they are stored. A UUID goes in as its 36 characters with hyphens, not as 16 bytes. Nothing is trimmed, and there is no terminator or separator.
- BLAKE2b takes a key of at most 64 bytes. With a longer one no token can be made; ronin then leaves the entry out of the answer, without an error, and a token that is presented does not match (ronin's own). The same with an empty key, which a registration refuses anyway. The message has no limit.
- No time, random value or name of the receiver goes in: the same two strings always give the same token.

## 2. When it is in the answer

`MigrateTokens` maps the ID of the **new** allocation to the token. So the key of the map is the replacement, while the token itself is made from the old allocation.

The answer goes to the node that has the new allocation. The server looks at each allocation of that node, and adds an entry if all of this holds:

- it has a `PreviousAllocation`;
- its `DesiredStatus` is neither `stop` nor `evict`;
- its group, in the job that the allocation carries, has an `ephemeral_disk` with `Migrate` true;
- the server still has the previous allocation, and that one is on another node;
- the server still has that other node.

`Sticky` is not looked at, nor is the `ClientStatus` of either allocation: the entry is there before the old allocation has ended, and stays once the new one runs. If a condition does not hold, the allocation is in `Allocs` as always and only its token is missing; that is no error. Without any token the map is empty, not nil.

## 3. How a presented token is compared

The node that has the old allocation compares. It needs no server for it: it knows its own `SecretID`, and the ID of the allocation that is asked for.

1. It computes the 64 bytes of §1 from the two.
2. It decodes the presented token as URL-safe base64 with padding. If that fails, the token does not match.
3. It compares the decoded bytes with its own in constant time. Another length does not match.

So the bytes are compared, not the text. How strict the reference is with a text that is not quite base64 (line breaks, unused bits that are set) is not known; ronin refuses it. A token made by §1 has neither.

## 4. Test vectors

All values are made up. Computed with Python's standard library, `base64.urlsafe_b64encode(hashlib.blake2b(message, key=key, digest_size=64).digest())`, both strings as UTF-8; the BLAKE2b MAC of OpenSSL 3 gives the same bytes.

<!-- // typos:off -->

1. Two UUIDs (36 and 36 bytes)
   - key `3f1c2d84-5a6b-4c7d-8e9f-0a1b2c3d4e5f`
   - message `b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a`
   - token `C5SHymnNSS8T7wcHK7owQaFGH6sNZlkTdKZXN-8y_HNVsffPLWpm-NW7I_PYDRBkukkfilTKGX3fXyjhr1FQ9w==`
2. The same two, swapped
   - key `b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a`
   - message `3f1c2d84-5a6b-4c7d-8e9f-0a1b2c3d4e5f`
   - token `jSJR7cNXeFZP_nHWj_Ede6YZOP21og4pbu5QpL0rcmL_hjqTVnF681ak17_no79lgFsAaj4mROOiPt71DPOtVA==`
3. One byte each
   - key `k`
   - message `a`
   - token `q9hyJZkflzRAj5xx0hzQSHDG9W-GuPFOKKmPcwchGGNJQO3zm2QsmoVjw0ewvgjI5JwgnySYw8gB9bqbhJ6u1Q==`
4. Not ASCII (19 and 8 bytes; `ü` and `é` are one code point each)
   - key `Schlüssel-鍵-🔑`
   - message `alloc-é`
   - token `4Ua7id8PpQSXMR82xsEidq2t_0S0bgPnuGyBTgXhzNvkXfjQL6XnC35WuDWUASE5-KrJHQYjHhQZyRvei9yWdA==`
5. The longest key (64 bytes), and a message longer than one BLAKE2b block (144 bytes)
   - key `0123456789abcdef`, four times in a row
   - message `b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a`, four times in a row
   - token `4t2qJvUqtSib3-bvhE8OuyVEN0sNj8GXB16LZIUXL8WqZaZOk0LteHp8hK1XxvL8tKl3NPpOoJjNWMSbcRRZaA==`

<!-- // typos:on -->

## 5. Against Nomad 2.0.7

| | v1.6.5 | 2.0.7, recorded |
|---|---|---|
| Length | 88 characters | the same |
| Alphabet | URL-safe base64, padded | the same, each ends in `==` |
| Key of the map | the ID of the replacement | the same |
| Who gets it | the node with the replacement | the same; the node that loses the allocation gets none |

No difference was seen. The fixture keeps the kind of a token only, but the raw runs that it was made from (`migrates` and `replaces`, each twice) have the values: 20 different tokens of 2.0.7 servers were computed again by §1 on 2027-01-02, and all agree. The key was the `SecretID` with which the other node had registered, the message the `PreviousAllocation` of the allocation whose ID is the key of the map.

The same runs show these conditions of §2, without an exception: who gets an entry; `migrate` true and false, and that `sticky` makes no difference; none without a `PreviousAllocation`; neither `ClientStatus` matters; the entry goes once the `DesiredStatus` of the replacement is `stop`.

*Open:* `evict`; a previous allocation on the same node; one that the server no longer has, or whose node it no longer has; how 2.0.7 compares a token (§3).
