from unittest import mock

import pytest

from bec_lib import plugin_helper
from bec_lib.logger import bec_logger
from bec_lib.messages import BECStatus
from bec_lib.service_config import ServiceConfig
from bec_lib.tests import fixtures
from bec_lib.tests.utils import ConnectorMock
from bec_server.scihub import SciHub
from bec_server.scihub.atlas.atlas_connector import AtlasConnector

# overwrite threads_check fixture from bec_lib,
# to have it in autouse


@pytest.fixture(autouse=True)
def threads_check(threads_check):
    yield
    bec_logger.logger.remove()


@pytest.fixture(autouse=True)
def clear_plugin_helper_caches():
    plugin_helper.plugin_repo_path.cache_clear()
    yield
    plugin_helper.plugin_repo_path.cache_clear()


class SciHubMocked(SciHub):
    def _start_metrics_emitter(self):
        pass

    def wait_for_service(self, name, status=BECStatus.RUNNING):
        pass

    def _start_atlas_connector(self):
        pass


@pytest.fixture()
def SciHubMock():
    config = ServiceConfig(
        redis={"host": "dummy", "port": 6379},
        service_config={
            "file_writer": {"plugin": "default_NeXus_format", "base_path": "./"},
            "log_writer": {"base_path": "./"},
        },
    )
    scihub_mocked = SciHubMocked(config, ConnectorMock)
    yield scihub_mocked
    scihub_mocked.shutdown()


# Register the fixture under a second name so Atlas has its own Redis instance.
connected_atlas_connector = fixtures.connected_connector


@pytest.fixture()
def atlas_connector(connected_connector, connected_atlas_connector):
    # Create a SciHub instance using the fakeredis connector
    config = ServiceConfig(
        redis={"host": "dummy", "port": 6379},
        service_config={
            "file_writer": {"plugin": "default_NeXus_format", "base_path": "./"},
            "log_writer": {"base_path": "./"},
        },
    )
    scihub_mocked = SciHubMocked(config, ConnectorMock)
    scihub_mocked.connector = connected_connector  # Replace with fakeredis connector

    atlas_connector = AtlasConnector(scihub_mocked, connected_connector, connected_atlas_connector)
    with (
        mock.patch.object(atlas_connector, "_load_environment"),
        mock.patch.object(atlas_connector, "_env_configured", True),
        mock.patch("bec_server.scihub.atlas.atlas_connector.AtlasPluginRepoEmitter"),
    ):
        atlas_connector.host = "test-host"
        atlas_connector.deployment_name = "test-deployment"
        atlas_connector.atlas_key = "test-key"
        atlas_connector.start()
        yield atlas_connector
    atlas_connector.shutdown()
    scihub_mocked.shutdown()


@pytest.fixture()
def config_handler(atlas_connector):
    with mock.patch.object(atlas_connector, "_start_config_request_handler"):
        yield atlas_connector.config_handler
