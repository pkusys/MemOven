"""MemOven on 17 bare-metal nodes.

The controller and 16 workers share an experiment LAN. Each node has
temporary local storage at /mo. See cloudlab/README.md for host setup.
"""

import geni.portal as portal
import geni.rspec.pg as pg
import geni.rspec.emulab

HARDWARE = "d430"
IMAGE = "urn:publicid:IDN+emulab.net+image+emulab-ops//UBUNTU22-64-STD"

request = portal.context.makeRequestRSpec()
lan = request.LAN("replay")
for i in range(17):
    name = "controller" if i == 0 else "worker%02d" % i
    node = request.RawPC(name)
    node.hardware_type = HARDWARE
    node.disk_image = IMAGE
    interface = node.addInterface("data")
    interface.addAddress(pg.IPv4Address("10.10.1.%d" % (i + 1), "255.255.255.0"))
    lan.addInterface(interface)
    volume = node.Blockstore("scratch%d" % i, "/mo")
    volume.size = "160GB" if i == 0 else "48GB"

portal.context.printRequestRSpec()
