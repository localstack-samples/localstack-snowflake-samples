# LocalStack Demo: Data Engineering with Apache Airflow, Snowflake, Snowpark, dbt & Cosmos

This project illustrates how to use LocalStack for AWS (MWAA and S3) together with LocalStack for Snowflake ([`localstack/snowflake`](https://hub.docker.com/r/localstack/snowflake)) to run a data transformation pipeline entirely on your local machine.

The code is based on the Snowflake Guide for [Data Engineering with Apache Airflow, Snowflake, Snowpark, dbt & Cosmos](https://quickstarts.snowflake.com/guide/data_engineering_with_apache_airflow).

## Prerequisites
- A valid [LocalStack for Snowflake license](https://www.localstack.cloud/pricing). Your license provides a [`LOCALSTACK_AUTH_TOKEN`](https://docs.localstack.cloud/getting-started/auth-token/).
- [Docker](https://docs.docker.com/get-docker/) with Docker Compose
- [`awslocal` CLI](https://docs.localstack.cloud/user-guide/integrations/aws-cli/#localstack-aws-cli-awslocal)
- [Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/installation/installation) (`snow`), used by `make test` to check the result

## Instructions

## Start LocalStack

The Snowflake emulator only emulates Snowflake, so this sample runs two containers with Docker Compose (see `docker-compose.yml`):

- `localstack-aws`: LocalStack for AWS, which runs MWAA and S3, on port 4566
- `localstack-snowflake`: the Snowflake emulator, on port 4567

Start both and wait until they are healthy:

```bash
export LOCALSTACK_AUTH_TOKEN=<your-auth-token>
make start
```

How the containers connect:

- `MAIN_DOCKER_NETWORK=airflow-snowflake` makes LocalStack start the MWAA Airflow container on the Compose network, so the DAG reaches the emulator at `http://snowflake:4566`. It uses plain HTTP, since the emulator's TLS certificate is for `snowflake.localhost.localstack.cloud`, not the service name.
- `SF_HOSTNAMES` lists the hostnames the emulator answers to: `snowflake.localhost.localstack.cloud` for clients on your machine, and `snowflake` for the Airflow container.
- `init.sf.sql` creates the `test` database at startup. `SNOWFLAKE_INIT_ACCOUNT=TEST` runs it in the account the connections use (`account=test`).

From your machine, connect to `snowflake.localhost.localstack.cloud` on port 4567, as in `profiles.yml`. Stop everything with `make stop`.

## Deploy the app

The sample application provides Makefile targets to simplify the setup process.

Run the following command to initialize the Airflow environment in LocalStack (this may take a couple of seconds). It uploads `requirements.txt` first, so the environment installs `astronomer-cosmos` and the Snowflake provider:
```
make init
```

Airflow and dbt do not share a Python environment, because their dependencies conflict (dbt needs newer `protobuf` and Snowflake connector versions than Airflow 3.0.6 allows):

- `requirements.txt` lists only what Airflow imports to load the DAG. Its first line applies the [constraints file](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html#constraints-files) of the environment's Airflow version, so `pip` cannot upgrade Airflow or the packages its image ships. The only pinned package is `astronomer-cosmos`, which the constraints file does not cover.
- dbt runs in its own virtual environment. The DAG uses the Cosmos [virtualenv execution mode](https://astronomer.github.io/astronomer-cosmos/getting_started/execution-modes.html#virtualenv): the first dbt task creates `/opt/airflow/dbt_venv` and installs the newest `dbt-snowflake` 1.x into it, and the following tasks reuse it. To use a specific dbt version, set it in `dbt_requirements` in `airflow_dag.py`.
- Airflow's own environment has no dbt, so Cosmos cannot run `dbt ls` to render the DAG. The DAG sets `LoadMode.CUSTOM`, which reads the models and their `ref()` calls with the Cosmos parser.

The environment runs Airflow 3.0.6 (`AIRFLOW_VERSION` in the `Makefile`) on Python 3.12. To use another Airflow version, change `AIRFLOW_VERSION` and the two versions in the constraints URL in `requirements.txt`.

After deploying the Airflow environment, you should be able to request its details, and extract the webserver URL:
```
awslocal mwaa get-environment --name my-mwaa-env
...
    "Status": "AVAILABLE",
    "WebserverUrl": "http://localhost.localstack.cloud:4510"
...
```

Now use the following command to deploy the Airflow DAG with our dbt transformation logic locally:
```
make deploy
```

LocalStack syncs the files from S3 into the Airflow container every 30 seconds. Once `airflow_dag.py` shows up in the container, restart the Airflow services so they load the DAG with the installed dependencies:
```
docker exec localstack-mwaa-000000000000-us-east-1-my-mwaa-env ls /opt/airflow/dags
make restart
```

To run the whole flow and check the result in one go, use `make test`. It creates the environment, deploys the DAG, triggers a run through the Airflow CLI, waits for it to succeed and checks that the `transform.PREPPED_DATA` view has rows.

## Use the Airflow UI to trigger a DAG run

Once the Airflow environment has spun up, and the DAG has been successfully deployed, you should be able to access the Airflow UI under http://localhost.localstack.cloud:4510/home
(Note that the port number may be different - make sure to copy the `WebserverUrl` from the output further above.)
You can use `localstack`/`localstack` as the username/password to log into the Airflow UI.

You can now trigger a DAG run from the UI. If all goes well, the DAG execution result should look something similar to this:

<image src="etc/airflow-screenshot.png" ></image>

## License

The code in this project is licensed under the Apache 2.0 License.
