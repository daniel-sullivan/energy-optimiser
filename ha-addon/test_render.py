"""Render only to temporary files with synthetic options; never launch the service."""
import json
from pathlib import Path
import subprocess
import tempfile
import tomllib
import unittest



class AddonRenderTests(unittest.TestCase):
    def test_native_fields_and_all_existing_control_values(self):
        root = Path(__file__).resolve().parent.parent
        # Golden config was rendered from v0.2.12 (32049e0) with synthetic
        # options, then stripped only of its two legacy integration sections.
        options=json.loads((root/"ha-addon/testdata/render-options.json").read_text())
        expected=json.loads((root/"ha-addon/testdata/control-config.json").read_text())
        current_script = (root / "ha-addon/run.sh").read_text()
        with tempfile.TemporaryDirectory() as directory:
            temp = Path(directory)
            (temp / "options.json").write_text(json.dumps(options))
            (temp / "options.py").write_text('''import json,sys,re
value=json.load(open(sys.argv[1])); query=sys.argv[2]; keys=query.endswith('|keys'); query=query.removesuffix('|keys')
for part in re.split(r'[.\\[\\]]+',query):
 if part: value=value[int(part)] if isinstance(value,list) else value.get(part)
if keys: print(' '.join(map(str,range(len(value)))))
elif isinstance(value,bool): print(str(value).lower())
elif value is None: print('null')
else: print(value)
''')
            def render(script, name):
                output = temp / (name + ".toml")
                # Stop before service exec and confine CONFIG to the fixture dir.
                script = script[:script.index("exec /usr/bin/energy-optimiser")]
                script = script.replace('CONFIG="/data/config.toml"', 'CONFIG="' + str(output) + '"')
                prelude = f'''bashio::config() {{ python3 "{temp}/options.py" "{temp}/options.json" "$1"; }}
bashio::config.has_value() {{ value=$(bashio::config "$1"); [ -n "$value" ] && [ "$value" != null ]; }}
bashio::addon.ingress_port() {{ echo 8099; }}
bashio::services.available() {{ return 1; }}
bashio::log.info() {{ :; }}
bashio::log.error() {{ :; }}
'''
                subprocess.run(["bash"], input=prelude + script, text=True, check=True, cwd=root)
                return tomllib.loads(output.read_text())
            after=render(current_script,"native")
            self.assertEqual(after.pop("device_monitor"), options["device_monitor"])
            self.assertEqual(expected, after, "non-integration config or control values changed")


if __name__ == "__main__":
    unittest.main()
