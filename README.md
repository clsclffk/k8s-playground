```
k8s-playground/
├── infra/
│   ├── vagrant/
│   │   └── Vagrantfile
│   ├── platform-cluster/
│   │   ├── scripts/
│   │   │   ├── common-setup.sh
│   │   │   ├── init-master.sh
│   │   │   └── join-worker.sh
│   │   └── calico/
│   │       └── custom-resources.yaml
│   └── lab-cluster/
│       ├── kubevirt/
│       │   ├── lab-vms.yaml
│       │   └── network-policy.yaml
│       ├── calico/
│       │   ├── custom-resources.yaml
│       │   └── vxlan-port.yaml
│       └── image/
│           ├── build-ubuntu-image.sh
│           ├── Dockerfile
│           ├── .gitignore
│           ├── noble-server-cloudimg-amd64.img
│           └── ubuntu-k8s-v2.qcow2
├── .gitignore
└── README.md
```