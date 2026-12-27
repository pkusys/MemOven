"""One MemOven controller and a configurable set of bare-metal workers."""

import geni.portal as portal
import geni.rspec.pg as pg
import geni.rspec.emulab

IMAGE = "urn:publicid:IDN+emulab.net+image+emulab-ops//UBUNTU24-64-STD"

pc = portal.context
request = pc.makeRequestRSpec()
pc.defineParameter("workers", "Workers", portal.ParameterType.INTEGER, 4,
                   legalValues=list(range(1, 17)),
                   longDescription="The profile adds one controller. Choose 4 for 3h4 or 16 for 3h16 and 24h16.")
pc.defineParameter("hardware", "Machine type", portal.ParameterType.NODETYPE, "d430",
                   longDescription="Use the same machine type for the controller and all workers.")
pc.defineParameter("extraDisk", "Add storage for a 24-hour replay", portal.ParameterType.BOOLEAN, False,
                   advanced=True, longDescription="Mount /mo on each node. Use --scratch /mo for the inventory.")
params = pc.bindParameters()

lan = request.LAN("replay")
for i in range(params.workers + 1):
    name = "controller" if i == 0 else "worker%02d" % i
    node = request.RawPC(name)
    node.hardware_type = params.hardware
    node.disk_image = IMAGE
    interface = node.addInterface("data")
    interface.addAddress(pg.IPv4Address("10.10.1.%d" % (i + 1), "255.255.255.0"))
    lan.addInterface(interface)
    if params.extraDisk:
        volume = node.Blockstore("scratch%d" % i, "/mo")
        volume.size = "240GB" if i == 0 else "64GB"

pc.printRequestRSpec()
