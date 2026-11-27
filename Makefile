# Common tasks. Requires a JDK 17+ (javac). Docker/kubectl targets need those tools and the variables noted below.
JAVA ?= java
SECONDS_CHAOS ?= 40
IMAGE ?= replaybuf:latest

.PHONY: build test chaos bench e2e results pytest image compose-up compose-hdfs-up k8s-apply k8s-chaos clean

build:            ## compile main + tests with javac (no dependencies)
	bash scripts/build.sh
test: build       ## 15 unit/integration tests (includes an 8 s chaos run)
	$(JAVA) -cp out:out-test rb.TestMain
pytest:           ## Python client tests (stdlib only)
	python3 -m unittest clients/python/test_replay_client.py
chaos: build      ## fault injection + linearizability check; non-zero exit on any violation
	$(JAVA) -cp out rb.chaos.Chaos --nodes=3 --seconds=$(SECONDS_CHAOS) --seed=1
bench: build      ## benchmark matrix -> results/bench.txt
	bash scripts/bench.sh results
e2e: build        ## 3 real JVMs over HTTP, kill -9 the leader, restart, compare state hashes
	bash scripts/e2e_local.sh
results: build    ## tests + chaos matrix + benchmarks -> results/
	bash scripts/run_all_results.sh
image:            ## docker build
	docker build -t $(IMAGE) .
compose-up:       ## 3 replicas + Prometheus + Grafana
	docker compose up --build
compose-hdfs-up:  ## same, with snapshots stored on a local HDFS (WebHDFS) namenode/datanode pair
	docker compose -f docker-compose.yml -f docker-compose.hdfs.yml up --build
k8s-apply:        ## needs kubectl context; set the image first:  make k8s-apply IMAGE=registry/path/replaybuf:tag
	sed "s|IMAGE|$(IMAGE)|" deploy/k8s/replaybuf.yaml | kubectl apply -f - && kubectl apply -f deploy/k8s/networkpolicy.yaml
k8s-chaos:        ## kill the leader pod repeatedly under write load, then compare state hashes
	bash scripts/k8s_chaos.sh 5
clean:
	rm -rf out out-test
