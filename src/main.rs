use anyhow::Context;
use etherparse::{LinkSlice, NetSlice, PacketBuilder, SlicedPacket, TransportSlice};
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::io::Write;
use xsk_rs::{
    config::{SocketConfig, UmemConfig},
    Umem,
    config::BindFlags,
    Socket,
};
use xsk_rs::config::XdpFlags;

const IFACE: &str = "veth-main";
const QUEUE_ID: u32 = 0;
const LISTEN_ADDR: &str = "10.10.10.1:12345";

fn main() -> anyhow::Result<()> {
    const RING_SIZE: u32 = 2048;
    const FRAME_SIZE: u32 = 2048;
    const FRAME_COUNT: u32 = RING_SIZE * 2;

    let listen_addr: SocketAddr = LISTEN_ADDR
        .parse()
        .context("failed to parse LISTEN_ADDR")?;

    let umem_config = UmemConfig::builder()
        .fill_queue_size(RING_SIZE.try_into().context("invalid fill queue size")?)
        .comp_queue_size(RING_SIZE.try_into().context("invalid comp queue size")?)
        .build()
        .context("failed to build UMEM config")?;

    let (umem, mut descs) = Umem::new(
        umem_config,
        NonZeroU32::new(FRAME_COUNT).context("FRAME_COUNT cannot be zero")?,
        false,
    )
        .context("failed to create UMEM")?;

    let socket_config = SocketConfig::builder()
        .rx_queue_size(RING_SIZE.try_into().context("invalid rx queue size")?)
        .tx_queue_size(RING_SIZE.try_into().context("invalid tx queue size")?)
        // .xdp_flags(XdpFlags::XDP_FLAGS_SKB_MODE)
        // .bind_flags(BindFlags::XDP_COPY)
        .build();

    let (mut tx_q, mut rx_q, fq_and_cq) =
        unsafe { Socket::new(socket_config, &umem, &IFACE.parse()?, QUEUE_ID) }
            .context("failed to create AF_XDP socket")?;
    let (mut fill_q, mut comp_q) = fq_and_cq.context("missing fill and comp queues")?;

    println!("AF_XDP echo server listening on {} (queue {})", IFACE, QUEUE_ID);
    println!("send UDP packets to {}", LISTEN_ADDR);

    unsafe {
        fill_q.produce(&descs[..RING_SIZE as usize]);
    }

    loop {
        let completed_count = unsafe { comp_q.consume(&mut descs) };
        if completed_count > 0 {
            unsafe {
                fill_q.produce(&descs[..completed_count]);
            }
        }

        let received_count = unsafe {
            rx_q.poll_and_consume(&mut descs, 1)
                .context("rx_q.poll_and_consume failed")?
        };
        if received_count == 0 {
            std::thread::sleep(std::time::Duration::from_millis(10));
            continue;
        }
        println!("Received {} packets", received_count);

        let received_descs_slice = &mut descs[..received_count];

        for desc in received_descs_slice.iter_mut() {
            let data_ro = unsafe { umem.data(desc) };
            println!("  - Packet size: {}", data_ro.len());

            let mut data_mut = unsafe { umem.data_mut(desc) };
            let mut frame_writer = data_mut.cursor();

            if let Some(response_len) =
                build_udp_echo_response(&data_ro, &mut frame_writer, listen_addr)
            {
                println!("    -> Sending echo response of size {}", response_len);
            }
        }

        unsafe {
            tx_q.produce_and_wakeup(received_descs_slice)
                .context("tx_q.produce_and_wakeup failed")?;
        }
    }
}

fn build_udp_echo_response<W: Write>(
    request_data: &[u8],
    writer: &mut W,
    listen_addr: SocketAddr,
) -> Option<usize> {
    let packet = SlicedPacket::from_ethernet(request_data).ok()?;

    let Some(link) = packet.link else { return None };
    let Some(net) = packet.net else { return None };
    let Some(transport) = packet.transport else { return None };

    let eth_header = match link {
        LinkSlice::Ethernet2(h) => h,
        _ => return None,
    };

    let udp_header = match transport {
        TransportSlice::Udp(h) => h,
        _ => return None,
    };

    match net {
        NetSlice::Ipv4(ipv4_slice) => {
            if ipv4_slice.header().destination_addr() != listen_addr.ip()
                || udp_header.destination_port() != listen_addr.port()
            {
                return None;
            }

            let builder = PacketBuilder::ethernet2(
                eth_header.destination(),
                eth_header.source(),
            )
            .ipv4(
                ipv4_slice.header().destination_addr().octets(),
                ipv4_slice.header().source_addr().octets(),
                255,
            )
            .udp(udp_header.destination_port(), udp_header.source_port());

            let payload = udp_header.payload();
            let response_len = builder.size(payload.len());            
            builder.write(writer, payload).ok()?;
            Some(response_len)
        }
        NetSlice::Ipv6(_) => {
            None
        }
        _ => None,
    }
}