``miniwdl zip``
===============

``miniwdl zip`` generates a ZIP file including a given WDL source code file and any other WDL files it imports. The ZIP file can be supplied directly to ``miniwdl run``, which can extract it automatically.

.. code-block:: bash

   $ miniwdl zip path/to/my.wdl
   $ miniwdl run my.wdl.zip input1=value1 ...

Optionally, you can also include a JSON file with default workflow inputs. Any command-line arguments provided at runtime are merged into (override) these defaults. The ZIP file includes a ``MANIFEST.json`` identifying the top-level WDL and inputs JSON, if present.

The archive stores the default inputs JSON at its root as ``default_input.json``, unchanged. When the archive runs, relative ``File`` and ``Directory`` paths in it resolve against the unpacked archive root.

To make paths work the same way in direct and archived runs, put the inputs JSON beside the main WDL file and write paths relative to that directory. For example, a JSON value of ``data/f.txt`` works with this layout:

.. code-block:: text

   project/
     main.wdl
     inputs.json
     data/f.txt

From ``project/``, bundle the data into the archive with:

.. code-block:: bash

   miniwdl zip main.wdl --input inputs.json --add data/f.txt

If a relative path isn't found in the archive, miniwdl also looks in the working directory, logging a deprecation warning if the file is found there. Prefer bundling the data with ``--add``, or use absolute paths for data outside the archive.

Source-relative files
---------------------

WDL 1.2+ workflows and tasks can refer to files by paths relative to the WDL source file containing them ("source-relative" paths), such as ``File ref = "data/ref.fa"``. ``miniwdl zip`` scans the declarations and call inputs in every WDL source file for plain literal references of this kind, and warns about each one the archive doesn't cover. Nothing is included automatically, so review the warnings and add what's needed. The warnings cover literal paths that:

* aren't included in the archive;
* don't exist, resolve outside the WDL source directory, or name a file where a directory is expected (or vice versa). (A missing path for an optional ``File?``/``Directory?`` is legitimate, and stays silent.)

Only plain literals are scanned. A path computed by an expression -- such as ``"data/" + sample + ".txt"``, or one chosen by ``select_first`` -- isn't warned about, because which file it names isn't known until run time; include the file with ``--add``, or sweep the whole source tree with ``--add-all-relative-files``. Literal paths passed to standard library functions, such as ``read_lines("data/list.txt")``, aren't detected either; include those files explicitly.

``--add``/``--additional`` includes other files, directories, or glob patterns, stored at the same location relative to the WDL source files. Adding a file -- or, for a ``Directory``, its whole tree -- covers the corresponding references, and their warnings stop.

``--add-all-relative-files`` (shorthand: ``--add-all``) includes every file under each WDL source directory (the main file's directory and every imported file's directory). In a git work tree, the included files are exactly those git accounts for -- tracked files, plus untracked files not excluded by git's standard ignore rules (``.gitignore`` files at every level of the work tree, ``.git/info/exclude``, and global excludes) -- as enumerated by running ``git ls-files`` directly, so the ignore semantics are git's own. Outside a git work tree, all files are included and no ignore rules are applied. If the ``git`` executable isn't available at all, that fallback applies only when there's no evidence the directory belongs to a repository (a ``.git`` directory or file in it or any parent directory, or a ``.gitignore`` in it, a parent directory, or anywhere in the tree); with such evidence, ``miniwdl zip`` stops with an error instead of sweeping files the ignore rules would have excluded -- install git, or drop ``--add-all-relative-files`` and use ``--add`` for specific files. Files inside git submodules aren't included either (git lists a submodule as a single entry); the archiver warns about each submodule it skips, and specific files from a submodule can be included with ``--add``. The swept files are listed in the archive's ``MANIFEST.json`` under ``addAllRelativeFileURLs``, and the command logs a summary of how many files (and bytes) the sweep included.

Command line
------------

.. highlight:: text

.. argparse::
   :module: WDL.CLI
   :func: create_arg_parser
   :prog: miniwdl
   :path: zip
   :nodescription:
   :nodefaultconst:
