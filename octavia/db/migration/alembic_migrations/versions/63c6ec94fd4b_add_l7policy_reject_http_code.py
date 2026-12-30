# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

"""Add the L7 policy reject HTTP response code.

Revision ID: 63c6ec94fd4b
Revises: 2574e1ba5794
Create Date: 2026-10-28 00:00:00.000000

"""

from alembic import op
import sqlalchemy as sa

revision = '63c6ec94fd4b'
down_revision = '2574e1ba5794'


def upgrade():
    op.add_column(
        'l7policy', sa.Column('reject_http_code', sa.Integer(), nullable=True))
