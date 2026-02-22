#/bin/sh

COMPONENT=$1

docker-compose logs -f $COMPONENT
