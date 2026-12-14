import sys

from ivm_bench.commands import registry

sys.exit(registry().run(sys.argv[1:]))
