#/bin/sh

COMPONENT=$1

docker-compose -f docker-compose.integration.yaml up -d $COMPONENT
