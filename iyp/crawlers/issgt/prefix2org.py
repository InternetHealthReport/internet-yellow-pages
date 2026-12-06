import argparse
import logging
import re
import sys
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from io import BytesIO
from ipaddress import ip_network
from itertools import combinations

import pandas as pd
import requests
from github import Github

from iyp import BaseCrawler, DataNotAvailableError

ORG = 'Internet Security & Society at Georgia Tech'
URL = 'https://github.com/ISS-GT/Prefix2Org'
NAME = 'issgt.prefix2org'

GITHUB_REPO = 'ISS-GT/Prefix2Org'
DATA_DIR = 'data'
FILE_PATTERN = re.compile(r'^prefix2org_(\d{4}-\d{2}-\d{2})\.parquet$')
# The parquet files are stored with Git LFS, i.e., the normal download URL only
# returns a pointer file.
LFS_URL = 'https://media.githubusercontent.com/media/{repo}/{branch}/{path}'

# Placeholder used by the dataset for missing values.
MISSING = 'NONE'

COLUMNS = [
    'prefix',
    'RIR',
    'Direct Owner (DO)',
    'DO Prefix',
    'DO Allocation Type',
    'Delegated Customer(s) (DC)',
    'DC Prefix(es)',
    'DC Allocation Type(s)',
    'Cluster ID',
]


def get_latest_dataset(github_repo: str, data_dir: str):
    """Return the date and download URL of the latest (based on the date in the
    file name) parquet file found in data_dir of the given repository.

    Returns (None, '') if no such file is found.
    """
    repo = Github().get_repo(github_repo)
    files = list()
    for file in repo.get_contents(data_dir):
        if match := FILE_PATTERN.match(file.name):
            files.append((match.group(1), file.path))
    if not files:
        return None, str()
    date, path = max(files)
    dataset_url = LFS_URL.format(repo=github_repo, branch=repo.default_branch, path=path)
    return datetime.strptime(date, '%Y-%m-%d').replace(tzinfo=UTC), dataset_url


class Crawler(BaseCrawler):
    def __init__(self, organization, url, name):
        super().__init__(organization, url, name)
        self.reference['reference_url_info'] = 'https://github.com/ISS-GT/Prefix2Org#readme'
        self.formatted_prefixes = dict()

    def format_prefix(self, prefix: str):
        """Return the compressed form of the prefix or None if it is invalid."""
        if prefix not in self.formatted_prefixes:
            try:
                self.formatted_prefixes[prefix] = ip_network(prefix).compressed
            except ValueError as e:
                logging.warning(f'Ignoring invalid prefix: {e}')
                self.formatted_prefixes[prefix] = None
        return self.formatted_prefixes[prefix]

    def run(self):
        """Fetch the latest Prefix2Org snapshot and push it to IYP."""
        dataset_time, dataset_url = get_latest_dataset(GITHUB_REPO, DATA_DIR)
        if not dataset_url:
            logging.error('Failed to find valid file in repository.')
            raise DataNotAvailableError('Failed to find valid file in repository.')
        # Dataset is produced monthly, but allow for some delay.
        if dataset_time < datetime.now(tz=UTC) - timedelta(days=90):
            logging.error(f'Failed to find recent dataset. Latest available: {dataset_time}')
            raise DataNotAvailableError(
                f'Failed to find recent dataset. Latest available: {dataset_time}'
            )
        self.reference['reference_url_data'] = dataset_url
        self.reference['reference_time_modification'] = dataset_time

        logging.info(f'Fetching {dataset_url}')
        req = requests.get(dataset_url)
        req.raise_for_status()
        df = pd.read_parquet(BytesIO(req.content), columns=COLUMNS)

        prefixes = set()
        orgs = set()
        # (prefix, organization, role, allocation_type, rir). The Whois entries of a
        # direct owner / delegated customer are repeated for each of their prefixes.
        managed_by = set()
        cluster_orgs = defaultdict(set)

        def add_whois_entry(prefix, org, role, allocation_type, rir):
            if prefix == MISSING or org == MISSING:
                return False
            prefix = self.format_prefix(prefix)
            if prefix is None:
                return False
            prefixes.add(prefix)
            orgs.add(org)
            managed_by.add((prefix, org, role, allocation_type, rir))
            return True

        for (
            prefix,
            rir,
            do_org,
            do_prefix,
            do_allocation_type,
            dc_orgs,
            dc_prefixes,
            dc_allocation_types,
            cluster_id,
        ) in df.itertuples(index=False, name=None):
            # Cluster IDs are computed for direct owners.
            if add_whois_entry(do_prefix, do_org, 'direct_owner', do_allocation_type, rir):
                cluster_orgs[cluster_id].add(do_org)
                # The prefix itself is managed by the direct owner of its covering DO
                # prefix.
                add_whois_entry(prefix, do_org, 'direct_owner', do_allocation_type, rir)
            for dc_org, dc_prefix, dc_allocation_type in zip(
                dc_orgs, dc_prefixes, dc_allocation_types
            ):
                add_whois_entry(dc_prefix, dc_org, 'delegated_customer', dc_allocation_type, rir)

        # Organizations in the same cluster are different names of the same
        # organization.
        sibling_of = set()
        for cluster in cluster_orgs.values():
            sibling_of.update(combinations(sorted(cluster), 2))

        prefix_id = self.iyp.batch_get_nodes_by_single_prop(
            'WhoisPrefix', 'prefix', prefixes, all=False, batch_size=100000
        )
        self.iyp.batch_add_node_label(list(prefix_id.values()), 'Prefix')
        org_id = self.iyp.batch_get_nodes_by_single_prop('Organization', 'name', orgs, all=False)

        managed_by_links = list()
        for prefix, org, role, allocation_type, rir in managed_by:
            props = {'role': role}
            # Do not add properties for missing values.
            if isinstance(allocation_type, str) and allocation_type != MISSING:
                props['allocation_type'] = allocation_type
            if isinstance(rir, str) and rir != MISSING:
                props['rir'] = rir
            managed_by_links.append(
                {
                    'src_id': prefix_id[prefix],
                    'dst_id': org_id[org],
                    'props': [self.reference, props],
                }
            )
        self.iyp.batch_add_links('MANAGED_BY', managed_by_links)

        sibling_of_links = [
            {'src_id': org_id[org0], 'dst_id': org_id[org1], 'props': [self.reference]}
            for org0, org1 in sibling_of
        ]
        self.iyp.batch_add_links('SIBLING_OF', sibling_of_links)

    def unit_test(self):
        return super().unit_test(['MANAGED_BY', 'SIBLING_OF'])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--unit-test', action='store_true')
    args = parser.parse_args()

    FORMAT = '%(asctime)s %(levelname)s %(message)s'
    logging.basicConfig(
        format=FORMAT,
        filename='log/' + NAME + '.log',
        level=logging.INFO,
        datefmt='%Y-%m-%d %H:%M:%S',
    )

    logging.info(f'Started: {sys.argv}')

    crawler = Crawler(ORG, URL, NAME)
    if args.unit_test:
        crawler.unit_test()
    else:
        crawler.run()
        crawler.close()
    logging.info(f'Finished: {sys.argv}')


if __name__ == '__main__':
    main()
    sys.exit(0)
