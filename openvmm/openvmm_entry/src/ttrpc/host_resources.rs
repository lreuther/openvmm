// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Opens the external resources of a VM again, for its worker.
//!
//! A live migration closes them on one node, and opens them on the other one. If it
//! fails, the first node opens them again.

use anyhow::Context;
use futures::executor::block_on;
use openvmm_defs::worker::HostResource;
use openvmm_defs::worker::HostResourceRequest;
use openvmm_helpers::disk::OpenDiskOptions;
use openvmm_helpers::disk::open_disk_type;
use openvmm_ttrpc_vmservice as vmservice;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;

/// How to open the external resources of a VM, by their names. A name is equal on both
/// nodes.
#[derive(Debug, Default)]
pub struct HostResources(BTreeMap<String, Settings>);

/// How to open an external resource that exists.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Settings {
    Disk {
        path: PathBuf,
        read_only: bool,
        direct: bool,
    },
}

impl Settings {
    /// Can block for a long time, for example on a network file system.
    fn open(self) -> anyhow::Result<HostResource> {
        match self {
            Self::Disk {
                path,
                read_only,
                direct,
            } => {
                let disk = open_disk_type(&path, OpenDiskOptions { read_only, direct });
                Ok(HostResource::Disk(block_on(disk)?))
            }
        }
    }
}

/// The name of a resource that is being opened.
struct Opening {
    name: String,
    all: Arc<Mutex<BTreeSet<String>>>,
}

impl Opening {
    fn new(name: &str, all: &Arc<Mutex<BTreeSet<String>>>) -> Option<Self> {
        all.lock().insert(name.into()).then(|| Self {
            name: name.into(),
            all: all.clone(),
        })
    }
}

impl Drop for Opening {
    fn drop(&mut self) {
        self.all.lock().remove(&self.name);
    }
}

impl HostResources {
    /// Contains only resources that this process can open by their name. The VM cannot
    /// migrate with others.
    pub fn new(config: &vmservice::VmConfig) -> Self {
        let mut this = Self::default();
        for disk in (config.devices_config.iter()).flat_map(|config| &config.scsi_disks) {
            let settings = Settings::Disk {
                path: disk.host_path.clone().into(),
                read_only: disk.read_only,
                direct: false,
            };
            // There is only one controller.
            this.0.insert(format!("scsi0/{}", disk.lun), settings);
        }
        for complex in config.pcie.iter().flat_map(|pcie| &pcie.root_complexes) {
            this.add_ports(&complex.root_ports);
        }
        this
    }

    fn add_ports(&mut self, ports: &[vmservice::PciePort]) {
        use vmservice::pcie_attachment::Kind;
        for port in ports {
            match port.attached.as_ref().and_then(|a| a.kind.as_ref()) {
                Some(Kind::Device(device)) => {
                    let name = format!("pcie/{}", port.name);
                    self.0.extend(device_settings(device).map(|s| (name, s)));
                }
                Some(Kind::Switch(switch)) => self.add_ports(&switch.downstream_ports),
                None => {}
            }
        }
    }

    /// Serves the requests of the VM worker until it ends.
    ///
    /// Each request has its own thread, because it can block. The worker waits for the
    /// answer, and this process can wait for the worker at the same time.
    pub async fn serve(self, mut requests: mesh::Receiver<HostResourceRequest>) {
        let all = Arc::default();
        while let Ok(HostResourceRequest::OpenResource(rpc)) = requests.recv().await {
            let (name, rpc) = rpc.split();
            let Some(settings) = self.0.get(&name).cloned() else {
                rpc.fail(anyhow::anyhow!("the VM has no resource {name}"));
                continue;
            };
            // The worker does not wait forever, but a blocked thread cannot be ended.
            let Some(opening) = Opening::new(&name, &all) else {
                rpc.fail(anyhow::anyhow!(
                    "the last request to open {name} is not complete"
                ));
                continue;
            };
            let thread = std::thread::Builder::new().name("open-resource".into());
            let result = thread.spawn(move || {
                let result = settings.open();
                // The worker can repeat its request as soon as it has the answer.
                drop(opening);
                rpc.handle_failable_sync(|()| result);
            });
            if let Err(error) = result.context("cannot create a thread") {
                tracing::error!(
                    error = error.as_ref() as &dyn std::error::Error,
                    name,
                    "cannot open an external resource"
                );
            }
        }
    }
}

fn device_settings(device: &vmservice::PcieDeviceKind) -> Option<Settings> {
    use vmservice::disk_backend::Kind as Backend;
    use vmservice::file_disk::Source;
    use vmservice::pcie_device_kind::Kind as Pcie;
    use vmservice::virtio_device::Kind as Virtio;
    let Some(Pcie::Virtio(vmservice::VirtioDevice { kind: Some(device) })) = &device.kind else {
        return None;
    };
    match device {
        Virtio::Blk(disk) => match disk.backend.as_ref()?.kind.as_ref()? {
            // `create_size_bytes` is not a part of the settings. The worker would lose the
            // content of its own disk otherwise.
            Backend::File(vmservice::FileDisk {
                source: Some(Source::Path(path)),
                direct,
                create_size_bytes: _,
            }) => Some(Settings::Disk {
                path: path.into(),
                read_only: disk.read_only,
                direct: *direct,
            }),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh::rpc::RpcSend;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::task::Spawn;
    use std::path::Path;
    use test_with_tracing::test;

    fn virtio_disk(port: &str, source: vmservice::file_disk::Source) -> vmservice::PciePort {
        let backend = vmservice::disk_backend::Kind::File(vmservice::FileDisk {
            source: Some(source),
            direct: false,
            create_size_bytes: Some(0x1000),
        });
        let device = vmservice::virtio_device::Kind::Blk(vmservice::VirtioBlk {
            backend: Some(vmservice::DiskBackend {
                kind: Some(backend),
            }),
            read_only: false,
            serial: None,
        });
        let device = vmservice::pcie_device_kind::Kind::Virtio(vmservice::VirtioDevice {
            kind: Some(device),
        });
        attach(
            port,
            vmservice::pcie_attachment::Kind::Device(vmservice::PcieDeviceKind {
                kind: Some(device),
            }),
        )
    }

    fn attach(port: &str, kind: vmservice::pcie_attachment::Kind) -> vmservice::PciePort {
        vmservice::PciePort {
            name: port.into(),
            attached: Some(vmservice::PcieAttachment { kind: Some(kind) }),
            ..Default::default()
        }
    }

    fn vm(scsi: &Path, ports: Vec<vmservice::PciePort>) -> vmservice::VmConfig {
        vmservice::VmConfig {
            devices_config: Some(vmservice::DevicesConfig {
                scsi_disks: vec![vmservice::ScsiDisk {
                    lun: 3,
                    host_path: scsi.to_str().unwrap().into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            pcie: Some(vmservice::PcieTopologyConfig {
                root_complexes: vec![vmservice::PcieRootComplex {
                    root_ports: ports,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn serve(
        driver: &DefaultDriver,
        vm: &vmservice::VmConfig,
    ) -> mesh::Sender<HostResourceRequest> {
        let (send, recv) = mesh::channel();
        driver
            .spawn("test", HostResources::new(vm).serve(recv))
            .detach();
        send
    }

    async fn open(
        requests: &mesh::Sender<HostResourceRequest>,
        name: &str,
    ) -> anyhow::Result<HostResource> {
        let result = requests.call_failable(HostResourceRequest::OpenResource, name.into());
        Ok(result.await?)
    }

    #[async_test]
    async fn opens_only_what_exists(driver: DefaultDriver) {
        use vmservice::file_disk::Source;
        let folder = tempfile::tempdir().unwrap();
        let [scsi, virtio, missing] = ["scsi", "virtio", "missing"].map(|f| folder.path().join(f));
        for file in [&scsi, &virtio] {
            std::fs::write(file, [7; 512]).unwrap();
        }
        let path = |path: &Path| Source::Path(path.to_str().unwrap().into());
        let switch = vmservice::PcieSwitch {
            name: "switch".into(),
            downstream_ports: vec![virtio_disk("inner", path(&virtio))],
        };
        let vm = vm(
            &scsi,
            vec![
                virtio_disk("missing", path(&missing)),
                virtio_disk("registered", Source::ResourceName("disk".into())),
                attach("outer", vmservice::pcie_attachment::Kind::Switch(switch)),
            ],
        );
        let requests = serve(&driver, &vm);
        // Several times, because an attempt can fail.
        for _ in 0..2 {
            for name in ["scsi0/3", "pcie/inner"] {
                open(&requests, name).await.unwrap();
            }
            // The client opened the disk of `registered`, so nobody can open it again.
            for name in ["pcie/missing", "pcie/registered", "scsi0/0"] {
                assert!(open(&requests, name).await.is_err(), "{name}");
            }
        }
        // The VM was created with this size. This must not happen again.
        for file in [&scsi, &virtio] {
            assert_eq!(std::fs::read(file).unwrap(), [7; 512]);
        }
        assert!(!missing.exists());
    }

    /// Returns how many handles of this process refer to a file.
    #[cfg(target_os = "linux")]
    fn handles(file: &Path) -> usize {
        let handles = std::fs::read_dir("/proc/self/fd").unwrap();
        handles
            .filter(|handle| {
                let target = std::fs::read_link(handle.as_ref().unwrap().path());
                target.is_ok_and(|target| target == file)
            })
            .count()
    }

    #[cfg(target_os = "linux")]
    #[async_test]
    async fn keeps_no_handle(driver: DefaultDriver) {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("disk");
        std::fs::write(&file, [0; 512]).unwrap();
        let requests = serve(&driver, &vm(&file, Vec::new()));
        let disk = open(&requests, "scsi0/3").await.unwrap();
        assert_eq!(handles(&file), 1);
        drop(disk);
        assert_eq!(handles(&file), 0);
    }

    /// Opening a file can take long. All other resources must not wait for it.
    #[cfg(target_os = "linux")]
    #[async_test]
    async fn blocks_only_one_resource(driver: DefaultDriver) {
        let folder = tempfile::tempdir().unwrap();
        let [blocks, disk] = ["pipe", "disk"].map(|file| folder.path().join(file));
        std::fs::write(&disk, [0; 512]).unwrap();
        let status = std::process::Command::new("mkfifo").arg(&blocks).status();
        assert!(status.unwrap().success());
        let path = vmservice::file_disk::Source::Path(disk.to_str().unwrap().into());
        let mut vm = vm(&blocks, vec![virtio_disk("p0", path)]);
        // The open for reading blocks until somebody opens the other side.
        vm.devices_config.as_mut().unwrap().scsi_disks[0].read_only = true;
        let requests = serve(&driver, &vm);
        let blocked = requests.call_failable(HostResourceRequest::OpenResource, "scsi0/3".into());
        open(&requests, "pcie/p0").await.unwrap();
        // Threads that nobody can end must not become more and more.
        assert!(open(&requests, "scsi0/3").await.is_err());

        // The worker does not wait any more.
        drop(blocked);
        let writer = std::fs::File::options().write(true).open(&blocks).unwrap();
        let mut result = open(&requests, "scsi0/3").await;
        while result.is_err() {
            pal_async::timer::PolledTimer::new(&driver)
                .sleep(std::time::Duration::from_millis(1))
                .await;
            result = open(&requests, "scsi0/3").await;
        }
        drop(writer);
    }
}
