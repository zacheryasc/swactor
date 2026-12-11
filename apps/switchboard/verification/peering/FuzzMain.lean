import Fuzz

set_option warningAsError true

def main : IO Unit := Switchboard.Peering.Fuzz.fuzzMain
