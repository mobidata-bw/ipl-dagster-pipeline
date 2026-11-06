# Copyright 2023 Holger Bruch (hb@mfdz.de)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# mypy: disable-error-code="operator,arg-type"
# We ignore operator and arg-type warnings, as failing if env vars are unset is explicitly intended

import logging
import os
import os.path

import docker
from dagster import AutomationCondition, graph_asset, op
from dagster_docker import docker_container_op

logger = logging.getLogger(__name__)

import_op = docker_container_op.configured(
    {
        # Note: We mirror ipl-orchestration's docker-compose.yaml here, the env vars & mounts should be kept in sync with it.
        'image': {'env': 'IPL_GTFS_IMPORTER_IMAGE'},
        'networks': [os.getenv('IPL_GTFS_IMPORTER_NETWORK')],
        'env_vars': [
            # todo: connect via pgbouncer?
            'PGHOST=gtfs-db',
            'PGPORT=5432',
            'PGUSER=' + os.getenv('IPL_GTFS_DB_POSTGRES_USER'),
            'PGPASSWORD=' + os.getenv('IPL_GTFS_DB_POSTGRES_PASSWORD'),
            'PGDATABASE=' + os.getenv('IPL_GTFS_DB_POSTGRES_DB'),
            'GTFS_IMPORTER_SCHEMA=' + os.getenv('IPL_GTFS_DB_POSTGRES_SCHEMA'),
            'GTFS_DOWNLOAD_URL=' + os.getenv('IPL_GTFS_IMPORTER_GTFS_DOWNLOAD_URL'),
            'GTFS_DOWNLOAD_USER_AGENT=' + os.getenv('IPL_GTFS_IMPORTER_GTFS_DOWNLOAD_USER_AGENT'),
            'GTFS_TMP_DIR=/var/gtfs',
            'POSTGREST_USER=' + os.getenv('IPL_GTFS_DB_POSTGREST_USER'),
            'POSTGREST_PASSWORD=' + os.getenv('IPL_GTFS_DB_POSTGREST_PASSWORD'),
            'POSTGREST_STATEMENT_COST_LIMIT=' + os.getenv('IPL_GTFS_API_COST_LIMIT'),
            'GTFSTIDY_BEFORE_IMPORT=' + os.getenv('IPL_GTFS_IMPORTER_GTFSTIDY_BEFORE_IMPORT'),
        ],
        'container_kwargs': {
            # > Remove the container when it has finished running. Default: False.
            'auto_remove': True,
            'volumes': [
                os.getenv('IPL_GTFS_IMPORTER_HOST_GTFS_OUTPUT_DIR') + ':/var/gtfs/:rw',
                os.getenv('IPL_GTFS_IMPORTER_HOST_CUSTOM_SCRIPTS_DIR') + ':/etc/gtfs',
                os.path.join(os.getenv('IPL_GTFS_IMPORTER_HOST_CUSTOM_SCRIPTS_DIR'), 'download.sh')
                + ':/importer/download.sh',
            ],
            # > CPU shares (relative weight).
            # from https://docs.docker.com/config/containers/resource_constraints/#configure-the-default-cfs-scheduler:
            # > --cpu-shares – Set this flag to a value greater or less than the default of 1024 to increase or reduce the container's weight, and give it access to a greater or lesser proportion of the host machine's CPU cycles. This is only enforced when CPU cycles are constrained. When plenty of CPU cycles are available, all containers use as much CPU as they need. In that way, this is a soft limit. --cpu-shares doesn't prevent containers from being scheduled in Swarm mode. It prioritizes container CPU resources for the available CPU cycles. It doesn't guarantee or reserve any specific CPU access.
            'cpu_shares': 512,
            'extra_hosts': (
                {os.getenv('IPL_GTFS_IMPORTER_EXTRA_HOST_HOSTNAME'): os.getenv('IPL_GTFS_IMPORTER_EXTRA_HOST_IP')}
                if os.getenv('IPL_GTFS_IMPORTER_EXTRA_HOST_HOSTNAME') and os.getenv('IPL_GTFS_IMPORTER_EXTRA_HOST_IP')
                else {}
            ),
        },
    },
    name='import_op',
)


@op
def reload_gtfs_api_config(gtfs_import):
    # Note: We mirror ipl-orchestration's `import-new-gtfs` Make target here.
    client = docker.from_env()

    container_name = os.getenv('IPL_GTFS_API_CONTAINER_NAME')
    if container_name == None:
        raise Exception(
            "Failed to reload gtfs-api's config because $IPL_GTFS_API_CONTAINER_NAME is unset or empty.",
        )
    container = client.containers.get(container_name)
    if container == None:
        logger.warning(
            f'Failed to reload gtfs-api\'s config because there is no container "{container_name}" (from $IPL_GTFS_API_CONTAINER_NAME).',
        )
        return

    # > To reload the configuration via signal, send a SIGUSR2 signal to the server process.
    # Note: We assume here that the PostgREST process is the container's root/only process.
    container.kill(signal='USR2')


@graph_asset(
    group_name='gtfs',
    automation_condition=(
        AutomationCondition.on_cron('0 1 * * *') & ~AutomationCondition.in_progress() | AutomationCondition.eager()
    ),
)
def gtfs():
    """
    Downloads, cleans, and imports the gtfs data
    """
    return reload_gtfs_api_config(import_op())
