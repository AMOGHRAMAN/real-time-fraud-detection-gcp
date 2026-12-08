"""Packaging for Dataflow.

Dataflow workers need the `pipeline` package installed so they can import the
transforms. Passing `--setup_file ./setup.py` when launching the job makes
Dataflow build and install this package on every worker.
"""

import setuptools

setuptools.setup(
    name="fraud-detection-pipeline",
    version="0.1.0",
    packages=setuptools.find_packages(include=["pipeline", "pipeline.*"]),
    install_requires=[
        "cloud-sql-python-connector[pg8000]>=1.12.0",
    ],
)
