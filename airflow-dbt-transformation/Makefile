AIRFLOW_CONTAINER = localstack-mwaa-000000000000-us-east-1-my-mwaa-env
# the constraints file in requirements.txt is the one of this Airflow version
AIRFLOW_VERSION = 3.0.6

usage:		## Shows usage for this Makefile
	@cat Makefile | grep -E '^[a-zA-Z_-]+:.*?## .*$$' | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'

install:    ## Install dependencies
	which awslocal || pip install 'awscli-local[ver1]'
	which snow || pip install snowflake-cli

start:      ## Start LocalStack for AWS and the Snowflake emulator, and wait until both are healthy
	docker compose up -d --wait

stop:       ## Stop both containers and remove the Airflow container
	-docker rm -f $(AIRFLOW_CONTAINER)
	docker compose down

logs:       ## Show the logs of both containers
	docker compose logs --tail 300

init:      ## Initialize the Airflow environment in LocalStack MWAA
	awslocal s3 mb s3://snowflake-airflow
	awslocal s3 cp requirements.txt s3://snowflake-airflow/
	-docker rm -f $(AIRFLOW_CONTAINER)
	awslocal mwaa create-environment --dag-s3-path /dags \
		--airflow-version $(AIRFLOW_VERSION) \
		--requirements-s3-path /requirements.txt \
		--execution-role-arn arn:aws:iam::000000000000:role/airflow-role \
		--network-configuration {} \
		--source-bucket-arn arn:aws:s3:::snowflake-airflow \
		--airflow-configuration-options agent.code=007,agent.name=bond \
		--name my-mwaa-env \
		--endpoint-url http://localhost.localstack.cloud:4566

deploy:     ## Deploy the DAG and the dbt project to the local Airflow instance
	awslocal s3 cp requirements.txt s3://snowflake-airflow/
	awslocal s3 cp packages.yml s3://snowflake-airflow/dags/
	awslocal s3 cp dbt_project.yml s3://snowflake-airflow/dags/
	awslocal s3 cp --recursive models s3://snowflake-airflow/dags/models
	awslocal s3 cp --recursive seeds s3://snowflake-airflow/dags/seeds
	awslocal s3 cp --recursive macros s3://snowflake-airflow/dags/macros
	awslocal s3 cp airflow_dag.py s3://snowflake-airflow/dags/

restart:    ## Restart the Airflow services so they pick up the synced DAG and dependencies
	docker exec $(AIRFLOW_CONTAINER) supervisorctl restart all

test:       ## Create the Airflow environment, deploy the DAG, run it and check the result
	./test.sh

.PHONY: usage install start stop logs init deploy restart test
