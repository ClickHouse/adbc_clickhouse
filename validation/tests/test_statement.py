# Copyright (c) 2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import adbc_driver_manager.dbapi
import adbc_drivers_validation.tests.statement as statement_tests

from . import clickhouse
from .marks import xfail


def pytest_generate_tests(metafunc) -> None:
    return statement_tests.generate_tests(clickhouse.QUIRKS, metafunc)


Base = statement_tests.TestStatement


class TestStatement(Base):
    # These bind fields named "0", "1", ..., but a ClickHouse query parameter name
    # must be an identifier. https://github.com/ClickHouse/adbc_clickhouse/issues/81
    # `test_parameter_execute` also binds 4 rows to a query, which accepts only one
    # bound row per execution.
    test_parameter_execute = xfail(
        Base.test_parameter_execute,
        "positional parameters are not supported",
        raises=adbc_driver_manager.dbapi.ProgrammingError,
    )
    test_parameter_null_typed = xfail(
        Base.test_parameter_null_typed,
        "positional parameters are not supported",
        raises=adbc_driver_manager.dbapi.InternalError,
    )
