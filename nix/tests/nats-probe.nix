# A NATS publish probe for the VM tests; see nats-probe.py.
pkgs: pkgs.writeScriptBin "nats-probe" ("#!${pkgs.python3}/bin/python3\n" + builtins.readFile ./nats-probe.py)
