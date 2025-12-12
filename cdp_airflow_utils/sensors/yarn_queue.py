from airflow.sensors.base import BaseSensorOperator
from airflow.utils.decorators import apply_defaults
import requests

from requests_gssapi import HTTPSPNEGOAuth


class YarnQueueCapacitySensor(BaseSensorOperator):

    @apply_defaults
    def __init__(self, yarn_rm_url, queue_name, max_usage_pct, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.yarn_rm_url = yarn_rm_url
        self.queue_name = queue_name
        self.max_usage_pct = max_usage_pct

    def poke(self, context):
        auth = HTTPSPNEGOAuth()

        url = f"{self.yarn_rm_url}/ws/v1/cluster/scheduler"
        response = requests.get(url, timeout=5, verify=False, auth=auth)
        response.raise_for_status()

        data = response.json()

        queues = (
            data["scheduler"]["schedulerInfo"]
            .get("queues", {})
            .get("queue", [])
        )

        target_queue = next(
            (q for q in queues if q["queuePath"] == self.queue_name),
            None,
        )

        if not target_queue:
            raise ValueError(f"YARN queue '{self.queue_name}' not found.")

        used_pct = float(target_queue.get("usedCapacity", 0.0))

        self.log.info(
            f"YARN queue {self.queue_name} usage: {used_pct} % "
            f"(max permitted {self.max_usage_pct} %)"
        )

        return used_pct < self.max_usage_pct
