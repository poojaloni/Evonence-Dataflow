import setuptools

setuptools.setup(
    name='advanced-dataflow-streaming',
    version='1.0.0',
    description='Advanced Dataflow Streaming Pipeline for E-Commerce Analytics',
    author='Your Name',
    author_email='your.email@example.com',
    url='https://github.com/yourusername/advanced-dataflow-streaming',
    packages=setuptools.find_packages(where='src'),
    package_dir={'': 'src'},
    install_requires=[
        'apache-beam[gcp]==2.52.0',
        'google-cloud-pubsub==2.18.4',
        'google-cloud-bigquery==3.13.0',
        'google-cloud-storage==2.10.0',
    ],
    python_requires='>=3.9',
    classifiers=[
        'Development Status :: 4 - Beta',
        'Intended Audience :: Developers',
        'Programming Language :: Python :: 3.9',
        'Programming Language :: Python :: 3.10',
        'Programming Language :: Python :: 3.11',
    ],
)
