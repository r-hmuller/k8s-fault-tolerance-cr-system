# -*- coding: utf-8 -*-
"""Perfil CloudLab (geni-lib) - Cluster Kubernetes Multi-Node (3 nos) para Experimento CRIU + FAISS.

Topologia:
- cp (Control Plane): XenVM leve (4 vCPUs, 8 GB RAM) ou RawPC menor
- registry (OCI Registry): RawPC com SSD/NVMe + 10GbE/25GbE
- worker1 (Worker Node FAISS + CRIU): RawPC com 64 GB RAM + 8-16 cores + SSD/NVMe + 10GbE/25GbE
  (opcionalmente habilitavel um worker2 identico para testes de migracao/failover cross-node)

Todos os nos compartilham a mesma LAN experimental de alta velocidade (10GbE/25GbE).
Recomendado no CloudLab Utah: hardware_type = "m510" (64 GB RAM, 256 GB NVMe, 10GbE)
ou "xl170" (64 GB RAM, 480 GB SSD, 25GbE).
"""

import geni.portal as portal
import geni.rspec.pg as pg

pc = portal.Context()

pc.defineParameter(
    "osImage",
    "Sistema Operacional",
    portal.ParameterType.IMAGE,
    "urn:publicid:IDN+emulab.net+image+emulab-ops//UBUNTU24-64-STD",
)
pc.defineParameter(
    "cpUseVM",
    "Usar XenVM (4 vCPUs, 8 GB RAM) para o Control Plane?",
    portal.ParameterType.BOOLEAN,
    True,
)
pc.defineParameter(
    "cpType",
    "Hardware Type do Control Plane (ignorado se cpUseVM=True)",
    portal.ParameterType.STRING,
    "m510",
)
pc.defineParameter(
    "registryType",
    "Hardware Type do Registry (SSD/NVMe + 10GbE recomendado)",
    portal.ParameterType.STRING,
    "m510",
)
pc.defineParameter(
    "workerType",
    "Hardware Type do(s) Worker(s) (64 GB RAM + SSD/NVMe recomendado)",
    portal.ParameterType.STRING,
    "m510",
)
pc.defineParameter(
    "numWorkers",
    "Numero de Worker Nodes (1 = falha de Pod; 2 = permite migracao cross-node)",
    portal.ParameterType.INTEGER,
    1,
)

params = pc.bindParameters()
request = pc.makeRequestRSpec()

lan = request.LAN("k8s-lan")
lan.best_effort = True
lan.vlan_tagging = False

# 1. Control Plane (10.10.1.10)
if params.cpUseVM:
    cp = request.XenVM("cp")
    cp.cores = 4
    cp.ram = 8192
else:
    cp = request.RawPC("cp")
    if params.cpType:
        cp.hardware_type = params.cpType
cp.disk_image = params.osImage
cp_if = cp.addInterface("if1")
cp_if.addAddress(pg.IPv4Address("10.10.1.10", "255.255.255.0"))
lan.addInterface(cp_if)

# 2. Registry OCI dedicado (10.10.1.20)
reg = request.RawPC("registry")
reg.disk_image = params.osImage
if params.registryType:
    reg.hardware_type = params.registryType
reg_if = reg.addInterface("if1")
reg_if.addAddress(pg.IPv4Address("10.10.1.20", "255.255.255.0"))
lan.addInterface(reg_if)

# 3. Worker Node(s) (10.10.1.31, 10.10.1.32, ...)
for i in range(1, params.numWorkers + 1):
    w = request.RawPC("worker{}".format(i))
    w.disk_image = params.osImage
    if params.workerType:
        w.hardware_type = params.workerType
    w_if = w.addInterface("if1")
    w_if.addAddress(pg.IPv4Address("10.10.1.{}".format(30 + i), "255.255.255.0"))
    lan.addInterface(w_if)

pc.printRequestRSpec(request)
