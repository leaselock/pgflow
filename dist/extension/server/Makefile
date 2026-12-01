EXTENSION = flow
MODULES =
DATA = $(wildcard flow--*.sql)

PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
