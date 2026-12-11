package netutil

import (
	"net"
	"os"
)

// DetectIP 返回本机对外可达 IP：优先 UDP 探测（不会真正发包），
// 回退到网卡枚举，最后回退到主机名。
func DetectIP() string {
	if ip := dialIP(); ip != "" {
		return ip
	}
	if ip := interfaceIP(); ip != "" {
		return ip
	}
	host, _ := os.Hostname()
	return host
}

func dialIP() string {
	conn, err := net.Dial("udp", "8.8.8.8:53")
	if err != nil {
		return ""
	}
	defer func() { _ = conn.Close() }()
	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok || addr.IP == nil {
		return ""
	}
	ip := addr.IP
	if ip.IsLoopback() || ip.IsUnspecified() || ip.IsLinkLocalUnicast() {
		return ""
	}
	return ip.String()
}

func interfaceIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, a := range addrs {
		ipnet, ok := a.(*net.IPNet)
		if !ok || ipnet.IP == nil {
			continue
		}
		ip := ipnet.IP
		if ip.To4() == nil {
			continue // 优先 IPv4，便于平台直连
		}
		if ip.IsLoopback() || ip.IsUnspecified() || ip.IsLinkLocalUnicast() {
			continue
		}
		return ip.String()
	}
	return ""
}

// AdvertiseAddr 将 addr 中的通配 host（空 / 0.0.0.0 / ::）替换为 detected，
// 保留端口；非通配 host 原样返回。addr 非法或无端口时原样返回。
func AdvertiseAddr(addr, detected string) string {
	if addr == "" {
		return ""
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		if detected == "" {
			return addr
		}
		return net.JoinHostPort(detected, port)
	}
	return addr
}
