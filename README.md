# CS 415 – Assignment 2: Distributed Mailbox

## Group 

- Logan Klein
- Wyll Roberts
- David Swedin
- Blake Williams

## Overview

This project implements a distributed mailbox system across four sites. Each site contains one frontend node and two storage nodes. Messages are routed to the user's home site and replicated for fault tolerance.

## Frontend Addresses

| Site | Group Member | Frontend Address |
|---|---|---|
| site-1 | Wyll Roberts | http://10.100.1.13:8000 |
| site-2 | David Swedin | http://10.100.1.15:8000 |
| site-3 | Blake Williams | http://10.100.1.20:8000 |
| site-4 | Logan Klein | http://10.100.1.11:8000 |

## How to Start a Site

Start both storage nodes before starting the frontend.

### Node 2 – Storage

```bash
cd ~/a2
python3 BackendNode.py --peer node-3 --data node2.log
```

### Node 3 – Storage

```bash
cd ~/a2
python3 BackendNode.py --peer node-2 --data node3.log
```

### Node 1 – Frontend

```bash
cd ~/a2
python3 frontend.py --site site-4 --storage2 http://node-2:8000 --storage3 http://node-3:8000
```

Replace `site-4` with the corresponding group member's site number.

## Verify the Site Is Running

Run the following command on node-1:

```bash
curl http://localhost:8000/status
```

This returns the status of the frontend, storage nodes, and other sites.
