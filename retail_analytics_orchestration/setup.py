from setuptools import find_packages, setup

setup(
    name="retail_analytics_orchestration",
    packages=find_packages(exclude=["retail_analytics_orchestration_tests"]),
    install_requires=[
        "dagster",
        "dagster-cloud"
    ],
    extras_require={"dev": ["dagster-webserver", "pytest"]},
)
