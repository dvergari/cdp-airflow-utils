# cdp-airflow-utils

**cdp-airflow-utils** is a Python library designed to facilitate the integration between Airflow instances on CDE (Cloudera Data Engineering) and the CDP (Cloudera Data Platform) ecosystem.

This package provides a suite of utilities and helper tools to streamline:
* DAG development
* Connection management
* Interaction with other platform services

Its goal is to ensure a more cohesive and robust workflow within the CDP environment.

## Requirements

* Python >= 3.10
* requests-gssapi >= 1.4.0
* apache-airflow >= 2.11.0

## Limitation

At the moment, this package includes only one sensor, intended to check YARN queue usage (capacity/consumption).

## Install in Cloudera Data Engineering (CDE)

To use this package in **Cloudera Data Engineering (CDE)**, you should package it locally and publish it to a PyPI-compatible repository, then create a custom Airflow Python environment in CDE.

### 1) Build distributable artifacts with `uv`

From the project root, build both the wheel (`.whl`) and source distribution (`.tar.gz`):


After the build completes, you will find the artifacts under the `dist/` folder (for example: `cdp_airflow_utils-<version>-py3-none-any.whl` and `cdp_airflow_utils-<version>.tar.gz`).

### 2) Upload artifacts to your preferred PyPI repository

Upload **both** the `.whl` and the `.tar.gz` to your PyPI repository (any PyPI-compatible repository is fine).

### 3) Create a custom Airflow Python virtual environment in CDE

Follow the official CDE documentation to create a custom Airflow Python resource (virtual environment) and configure it to install `cdp-airflow-utils` from your PyPI repository:

https://docs.cloudera.com/data-engineering/1.5.5/orchestrate-workflows/topics/cde-create-custom-airflow-python-resource.html

Once the environment is created and activated, you can import and use the library from your Airflow code.

## YARN Queue Capacity Sensor

The **YARN Queue Capacity Sensor** is designed to control DAG execution based on the current utilization of a specific YARN queue.

Its goal is to let the DAG proceed **only when the queue usage percentage is below a user-defined threshold** (`max_usage_pct`). At each poke, the sensor queries the YARN ResourceManager and evaluates the queue’s current used capacity. If the queue usage is lower than the configured threshold, the sensor succeeds and downstream tasks can run; otherwise, it keeps waiting and re-checking until the condition is met (or the sensor times out).

### Kerberos requirement

This sensor requires the target cluster to be **Kerberized**, as it authenticates against the YARN ResourceManager using Kerberos/SPNEGO.



### Usage

When creating the sensor, configure the following properties:

* queue_name: The full path of the YARN queue to monitor (e.g. `root.default`)
* yarn_rm_url: The URL of the YARN ResourceManager (e.g. `https://master-node-1.my-company.com:8090`)
* max_usage_pct: The maximum allowed queue usage percentage

```
from airflow import DAG

from cdp_airflow_utils.sensors.yarn_queue import YarnQueueCapacitySensor
from airflow.operators.empty import EmptyOperator


with DAG('testdag', schedule_interval=None) as dag:
    sensor = YarnQueueCapacitySensor(
        task_id='wait_for_yarn_capacity',
        queue_name='root.default',
        yarn_rm_url="https://ccycloud-2.cdcdemo.root.comops.site:8090",
        max_usage_pct=30,
        poke_interval=60,
        timeout=4 * 3600,
        mode="reschedule"
    )

    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end')

    start >> sensor >> end


if __name__ == '__main__':
    dag.test()

```
