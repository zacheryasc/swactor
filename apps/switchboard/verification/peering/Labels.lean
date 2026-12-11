import Basic

set_option warningAsError true

/-!
Label-validity differential corpus.

The explicit cases pin the byte/`Cc` boundary that the implementation enforces.
The deterministic generator produces pseudo-random byte strings, keeps the ones
that are valid UTF-8, and records the model verdict. The Rust
`label_predicate_matches_model_corpus` test regenerates the same bytes with the
same LCG and compares `validate_label` against this verdict table.
-/

namespace Switchboard.Peering

namespace Labels

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def hexUtf8 (text : String) : String :=
  String.join (text.toUTF8.toList.map (fun b =>
    let n := b.toNat
    String.ofList [hexDigit (n / 16), hexDigit (n % 16)]))

def chars (n : Nat) : Char → String :=
  fun c => String.ofList (List.replicate n c)

def explicit : List (String × Bool) :=
  [ ("", false),
    (chars 128 'x', true),
    (chars 129 'x', false),
    (chars 64 (Char.ofNat 0xE9), true),
    (chars 128 (Char.ofNat 0xE9), false),
    (String.singleton (Char.ofNat 0x7F), false),
    (String.singleton (Char.ofNat 0x85), false),
    (String.singleton (Char.ofNat 0x9F), false),
    (String.singleton (Char.ofNat 0x1F), false),
    ("a" ++ String.singleton (Char.ofNat 0xA0), true),
    ("héllo-€-𝒜", true),
    (chars 42 (Char.ofNat 0xE9) ++ String.ofList (List.replicate 44 'x'), true),
    (chars 42 (Char.ofNat 0xE9) ++ String.ofList (List.replicate 45 'x'), false) ]

/-- 64-bit LCG shared with the Rust differential test. -/
def next (state : UInt64) : UInt64 :=
  state * 6364136223846793005 + 1442695040888963407

/-- Unicode scalars chosen to exercise every label boundary class: `Cc`
    controls, printable ASCII, multi-byte scalars, and the byte ceiling. -/
def scalarPool : List Nat :=
  [0x00, 0x01, 0x07, 0x09, 0x0A, 0x0D, 0x1F, 0x20,
   0x41, 0x5A, 0x61, 0x7A, 0x7E, 0x7F, 0x80, 0x85,
   0x9F, 0xA0, 0xE9, 0x20AC, 0x1F600, 0x1D49C, 0x10FFFF, 0xFFFD]

structure Generated where
  state : UInt64
  text : String
deriving Repr

partial def charsOf (state : UInt64) : Nat → UInt64 × List Char
  | 0 => (state, [])
  | n + 1 =>
    let first := next state
    let scalar := scalarPool.getD (first % UInt64.ofNat scalarPool.length).toNat 0x41
    let (last, rest) := charsOf first n
    (last, Char.ofNat scalar :: rest)

/-- Deterministic random valid-UTF-8 corpus. Each scalar is selected from
    `scalarPool`; the sequence is valid UTF-8 by construction. -/
partial def random (state : UInt64) (count : Nat) : Nat → List Generated → List Generated
  | fuel, acc =>
    if acc.length >= count || fuel = 0 then acc.reverse
    else
      let lengthState := next state
      let length := (lengthState % 80).toNat
      let (current, chars) := charsOf lengthState length
      random current count (fuel - 1) ({ state := current, text := String.ofList chars } :: acc)

def corpus (generated : List Generated) : List (String × Bool) :=
  explicit ++ generated.map (fun g => (g.text, labelValidB (some g.text)))

def main : IO Unit := do
  let generated := random 0x5EED1234ABCDEF01 512 100000 []
  for (text, ok) in corpus generated do
    IO.println s!"{hexUtf8 text}\t{ok}"

end Labels

end Switchboard.Peering
