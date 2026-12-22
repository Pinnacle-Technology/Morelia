##################################
Contributing to Morelia 👷‍♀️
##################################

So, you want to contribute to Morelia? Well, this is the place to be! 

=========================================================
Setting Up a Morelia Development Enviornment 🧑‍🏭
=========================================================

The first step to setting up a Morelia development enviornment is
to follow the "Setting Up Your Enviornment" section on the
:doc:`getting started page </getting_started>`.

After that, clone an up to date copy of the `source code repository <https://github.com/Pinnacle-Technology-Inc/Morelia>`_.

----------------------------------------------------------
Constructing a Python Environment with Anaconda 🧑‍🍳
----------------------------------------------------------
If you do not want to use Anaconda to install the project dependencies,
``pip`` will automatically install them when we install Morelia
for development.
Therefore, this step is technically optional, but **highly recommended**.
Anaconda is a fantastic tool for managing Python environments
and makes setting one up for Morelia a breeze.

To get started, begin by installing Anaconda (or Miniconda) if
you do not already have it. Download the installer `here <https://www.anaconda.com/download>`_.

After Anaconda is installed, running the following command
in the top level directory of your cloned repo
downloads and sets up all the dependencies for Morelia.

.. code-block::

   conda env create -f environment.yml

--------------------------------------
Installing Morelia for Development 🚜
--------------------------------------
After you have cloned the source code (and hopefully set up an Anaconda environment, but again, that step is not strictly required),
the last step is to install Morelia itself for development! Currently, the way to do this is using ``pip`` to create an **editable install**.
This allows us to treat Morelia as if it is a package installed in our environment, but the package will automatically update as we make
changes to the source code. Therefore, **there is no need to reinstall Morelia each time**.

To create this editable install, run the following in the top level of your repository:

.. code-block::

   pip install -e .

=================
Running Tests 🧪
=================

Building out tests for Morelia is an ongoing effort, but is done using the `pytest <https://docs.pytest.org/en/stable/>`_ framework.
The current tests for Morelia can be found in the ``tests`` directory. To run the tests, use the following command from the top-level
of your repository

.. code-block::

   pytest

It is worth noting that there is also an ``old_tests`` folder. These scripts are from a deprecated testing framework that require physical devices to 
be plugged into your computer. Currently, these are still in the repository as they can be useful for in-house testing of devices or testing
some older functionality that do not yet have pytest tests written. The future of these files is uncertain, but for now they are there so
it's probably useful to know what they are.

----------------
Testing Watchdog
----------------

Run the Watchdog suite without hardware from the repository root.

.. code-block:: powershell

   python -m pip install -e ".[tests]"
   python -m pytest -q tests/Watchdog

The suite skips the 20 kHz load test by default. To simulate 30 seconds
of 8401HR data followed by a stall, run

.. code-block:: powershell

   $previous = $env:MORELIA_WATCHDOG_LOAD_SECONDS
   try {
       $env:MORELIA_WATCHDOG_LOAD_SECONDS = "30"
       python -m pytest -s tests/Watchdog/test_stream_load.py
   } finally {
       $env:MORELIA_WATCHDOG_LOAD_SECONDS = $previous
   }

The test checks packet order, sample rate, and the response to a stalled
worker. Test USB reconnection and recording continuity on the device.

-----------------------
Custom Watchdog workers
-----------------------

Watchdog rebuilds a stream from the source and sink classes and their
``get_dict()`` values. On Windows, use importable classes and picklable
arguments. For custom construction, pass a ``reconstruction_hook`` that
accepts a stream index and returns ``(source, sinks)``.

To customize process control, pass a ``DataFlowMonitor`` subclass as
``dataflow_monitor_factory``. The monitor runs ``_start_worker``,
``_stop_worker``, and ``_clear_worker_state`` under lifecycle locks.
The stop hook receives a stop event that is already set. When all streams
stop together, they share one deadline.

==========================
Building Documentation 📜
==========================

Edit the reStructuredText files in ``docs/source``. For example, the
:doc:`watchdog` guide lives in ``docs/source/watchdog.rst``. Both READMEs
link to that file. Sphinx builds the API reference from Python docstrings
using ``sphinx.ext.autodoc`` and ``sphinx-autodoc-typehints``.

From the repository root, install the documentation dependencies and
build the HTML in PowerShell.

.. code-block:: powershell

   python -m pip install -e ".[docs]"
   .\docs\make.bat html

On Linux or macOS, use ``make -C docs html`` for the build. To rebuild all
pages and treat warnings as errors on any platform, run

.. code-block:: console

   python -m sphinx -E -a -W --keep-going -b html docs/source docs/build/html

Open ``docs/build/html/index.html`` to check the navigation and links.
Commit the source files only. A push to ``integration`` triggers the
documentation workflow, which builds the HTML and deploys it to GitHub Pages.

=========================
Uploading to PyPI 📦
=========================

Morelia is on the Python Package Index! New versions are automatically packaged an uploaded by a GitHub Actions CI pipeline within the repo that runs
*every time a new tag is pushed*. In order to make sure that the run succeeds, **make sure that the version of the tag you pushed matches
the version number in the pyproject.toml file.** If these versions do not match, the run will likely fail. Specifically,
if the version number is not updated, it will try to upload a version to PyPI that is already present, causing things to implode.
Note that if you are not a maintainer,
you will not have permissions to push a tag to GitHub.
