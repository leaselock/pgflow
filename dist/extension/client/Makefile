EXTENSION = flow_client
MODULES =
DATA = $(wildcard flow_client--*.sql)

PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
