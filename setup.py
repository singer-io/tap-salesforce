#!/usr/bin/env python

from setuptools import setup

setup(name='tap-salesforce',
      version='2.13.1',
      description='Singer.io tap for extracting data from the Salesforce API',
      author='Stitch',
      url='https://singer.io',
      classifiers=['Programming Language :: Python :: 3 :: Only'],
      py_modules=['tap_salesforce'],
      install_requires=[
          'ciso8601>=2.3.1,<3',
          'requests==2.33.0',
          'singer-python==6.8.0',
          'xmltodict==1.0.2',
      ],
      entry_points='''
          [console_scripts]
          tap-salesforce=tap_salesforce:main
      ''',
      packages=['tap_salesforce', 'tap_salesforce.salesforce'],
      package_data = {
          'tap_salesforce/schemas': [
              # add schema.json filenames here
          ]
      },
      include_package_data=True,
)
