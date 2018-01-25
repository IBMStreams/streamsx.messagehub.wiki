The following steps can be followed to generate new SPLDocs for the toolkit. 

**NOTE:** It is recommended that a new repository be cloned in `/tmp` to isolate doc generation from development work.

0. `cd /tmp`
1. `git clone git@github.com:IBMStreams/streamsx.messagehub.git`
2. `cd streamsx.messagehub`
3. `./gradlew spldoc`
4. `git checkout gh-pages`
5. `mkdir docs/vX.Y.Z`
5. `cp -r docs/spldoc docs/vX.Y.Z` -> i.e. *v1.1.0*
5. Edit `_layouts/home.html` (for example, insert the new links for the documentation)
5. `git add _layouts/home.html`
6. `git add docs/vX.Y.Z` -> ***Do not*** add `docs/spldoc` to the index
7. `git commit -m "Update docs for vX.Y.Z`
8. `git push -u origin`
