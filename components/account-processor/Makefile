REGISTRY        := cr.higorn.dev
NAME            := mybank-account-processor
IMAGE           := $(REGISTRY)/$(NAME):latest

.PHONY: build

build:
	mvn clean package -DskipTests

docker: build
	docker build -t $(IMAGE) .

test:
	mvn test

integration-test:
	mvn test -Pintegration