# Credit Scoring with Snowpark & LocalStack

This notebook demonstrates how to use Snowpark for Python to perform exploratory data analysis (EDA) on a credit scoring dataset. This notebook uses LocalStack's Snowflake emulator to run Snowflake data pipelines locally.

## Prerequisites
- A valid [LocalStack for Snowflake license](https://www.localstack.cloud/pricing). Your license provides a [`LOCALSTACK_AUTH_TOKEN`](https://docs.localstack.cloud/getting-started/auth-token/).
- [`lstk`](https://docs.localstack.cloud/snowflake/developer-tools/lstk/) 2.0.0 or later, with [`LOCALSTACK_AUTH_TOKEN`](https://docs.localstack.cloud/getting-started/auth-token/) environment variable set
- [LocalStack for Snowflake](https://hub.docker.com/r/localstack/snowflake) (`localstack/snowflake`), which `lstk` pulls for you
- [Snowpark for Python](https://docs.snowflake.com/en/developer-guide/snowpark/python/index)
- [Jupyter Notebook](https://jupyter.org/)

## Start LocalStack

```bash
export LOCALSTACK_AUTH_TOKEN=<your-auth-token>
make start
```

This runs `lstk start --type snowflake`, which pulls LocalStack for Snowflake, starts it and waits until it is ready. Run `make stop` to stop it.

Without `lstk`, start it with Docker:

```bash
docker run --rm -it -p 127.0.0.1:4566:4566 -p 127.0.0.1:443:443 \
  -e LOCALSTACK_AUTH_TOKEN=${LOCALSTACK_AUTH_TOKEN:?} localstack/snowflake:latest
```

## Running the notebook

Start a Jupyter Notebook server and open the notebook in your browser.

```bash
jupyter notebook
```

Open the `credit-scoring-eda.ipynb` notebook and run the cells to see the results. Follow the instructions in the notebook to install the required packages and connect to the Snowflake emulator.

## Testing

```bash
make install
make start
make test
```

`make test` runs every cell of the notebook with `nbconvert` and checks the results in Snowflake.

## License

This code is available under the Apache 2.0 license.
