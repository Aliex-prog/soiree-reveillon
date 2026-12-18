// Soirée du réveillon : petit serveur local.
// Il sert l'appli, lit le dossier « Blind test soirée » et relaie les buzzers
// des téléphones par le wifi de la maison (sans passer par internet).
package main

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

//go:embed web
var webFS embed.FS

const mediaName = "Blind test soirée"

const version = 5

var upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

type client struct {
	conn *websocket.Conn
	role string
	code string
	mu   sync.Mutex
}

func (c *client) send(msg []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	c.conn.WriteMessage(websocket.TextMessage, msg)
}

type hub struct {
	mu      sync.Mutex
	clients map[*client]bool
	last    map[string][]byte // dernier état envoyé par l'ordinateur, par code
}

var h = &hub{clients: map[*client]bool{}, last: map[string][]byte{}}

func (h *hub) add(c *client) {
	h.mu.Lock()
	h.clients[c] = true
	last := h.last[c.code]
	h.mu.Unlock()
	if c.role == "phone" && last != nil {
		c.send(last)
	}
}

func (h *hub) remove(c *client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
}

func (h *hub) relay(from *client, msg []byte) {
	h.mu.Lock()
	if from.role == "host" {
		h.last[from.code] = msg
	}
	var to []*client
	for c := range h.clients {
		if c != from && c.code == from.code && c.role != from.role {
			to = append(to, c)
		}
	}
	h.mu.Unlock()
	for _, c := range to {
		go c.send(msg)
	}
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	role := r.URL.Query().Get("role")
	if role != "host" {
		role = "phone"
	}
	c := &client{conn: conn, role: role, code: r.URL.Query().Get("code")}
	h.add(c)
	defer func() { h.remove(c); conn.Close() }()
	conn.SetReadLimit(64 << 10)
	conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	conn.SetPongHandler(func(string) error { conn.SetReadDeadline(time.Now().Add(30 * time.Second)); return nil })
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				c.mu.Lock()
				c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(3*time.Second))
				c.mu.Unlock()
			}
		}
	}()
	if c.role == "phone" {
		// Le programme renvoie lui-même le dernier état aux téléphones toutes les 1,5 s :
		// ils restent « connectés » même si le navigateur du PC ralentit la page (fenêtre cachée).
		go func() {
			t := time.NewTicker(1500 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-stop:
					return
				case <-t.C:
					h.mu.Lock()
					last := h.last[c.code]
					h.mu.Unlock()
					if last != nil {
						c.send(last)
					}
				}
			}
		}()
	}
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		if string(msg) == "ping" {
			c.send([]byte("pong"))
			continue
		}
		h.relay(c, msg)
	}
}

// Adresses de l'ordinateur sur le réseau de la maison, les plus probables d'abord.
func lanIPs() []string {
	type cand struct {
		ip    string
		score int
	}
	var out []cand
	ifs, _ := net.Interfaces()
	for _, it := range ifs {
		if it.Flags&net.FlagUp == 0 || it.Flags&net.FlagLoopback != 0 {
			continue
		}
		name := strings.ToLower(it.Name)
		addrs, _ := it.Addrs()
		for _, a := range addrs {
			ipn, ok := a.(*net.IPNet)
			if !ok || ipn.IP.To4() == nil {
				continue
			}
			ip := ipn.IP.To4()
			s := 0
			switch {
			case ip[0] == 192 && ip[1] == 168:
				s = 30
			case ip[0] == 10:
				s = 20
			case ip[0] == 172 && ip[1] >= 16 && ip[1] <= 31:
				s = 10
			case ip[0] == 169 && ip[1] == 254:
				s = -50
			}
			for _, bad := range []string{"vethernet", "virtual", "vmware", "vbox", "hyper-v", "wsl", "docker", "loopback", "bluetooth", "tailscale", "zerotier", "vpn"} {
				if strings.Contains(name, bad) {
					s -= 40
				}
			}
			if strings.Contains(name, "wi-fi") || strings.Contains(name, "wifi") || strings.Contains(name, "wlan") || strings.Contains(name, "ethernet") {
				s += 5
			}
			out = append(out, cand{ip.String(), s})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].score > out[j].score })
	var ips []string
	for _, c := range out {
		ips = append(ips, c.ip)
	}
	return ips
}

func findMedia() string {
	var dirs []string
	if exe, err := os.Executable(); err == nil {
		dirs = append(dirs, filepath.Join(filepath.Dir(exe), mediaName))
	}
	if home, err := os.UserHomeDir(); err == nil {
		dirs = append(dirs, filepath.Join(home, "Downloads", mediaName), filepath.Join(home, "Téléchargements", mediaName), filepath.Join(home, "Desktop", mediaName))
	}
	if wd, err := os.Getwd(); err == nil {
		dirs = append(dirs, filepath.Join(wd, mediaName))
	}
	for _, d := range dirs {
		if _, err := os.Stat(filepath.Join(d, "playlist.json")); err == nil {
			return d
		}
	}
	return ""
}

func openBrowser(url string) {
	switch runtime.GOOS {
	case "windows":
		exec.Command("rundll32", "url.dll,FileProtocolHandler", url).Start()
	case "darwin":
		exec.Command("open", url).Start()
	default:
		exec.Command("xdg-open", url).Start()
	}
}

func main() {
	media := findMedia()
	// Déjà lancé ? On ouvre simplement la page au lieu de démarrer un second programme.
	for p := 8031; p < 8041; p++ {
		cl := http.Client{Timeout: 700 * time.Millisecond}
		if r, err := cl.Get(fmt.Sprintf("http://127.0.0.1:%d/api/info", p)); err == nil {
			var j map[string]any
			json.NewDecoder(r.Body).Decode(&j)
			r.Body.Close()
			if j["local"] == true && j["v"] == float64(version) {
				fmt.Println("Le programme tourne déjà : j'ouvre la page.")
				openBrowser(fmt.Sprintf("http://localhost:%d/", p))
				time.Sleep(4 * time.Second)
				return
			}
			if j["local"] == true {
				fmt.Println("Une ANCIENNE version du programme est encore ouverte.")
				fmt.Println("Ferme sa fenêtre noire : celle-ci démarrera toute seule ensuite.")
				for {
					time.Sleep(time.Second)
					if _, err := cl.Get(fmt.Sprintf("http://127.0.0.1:%d/api/info", p)); err != nil {
						break
					}
				}
				break
			}
		}
	}
	port := 0
	var ln net.Listener
	for p := 8031; p < 8041; p++ {
		l, err := net.Listen("tcp", fmt.Sprintf(":%d", p))
		if err == nil {
			ln, port = l, p
			break
		}
	}
	if ln == nil {
		fmt.Println("Impossible de démarrer : les ports 8031 à 8040 sont déjà utilisés.")
		fmt.Println("Appuie sur Entrée pour fermer.")
		fmt.Scanln()
		return
	}
	sub, _ := fs.Sub(webFS, "web")
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", wsHandler)
	mux.HandleFunc("/api/info", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		json.NewEncoder(w).Encode(map[string]any{"v": version, "local": true, "ips": lanIPs(), "port": port, "media": media != ""})
	})
	if media != "" {
		mux.Handle("/media/", http.StripPrefix("/media/", http.FileServer(http.Dir(media))))
	}
	static := http.FileServer(http.FS(sub))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		static.ServeHTTP(w, r)
	})
	fmt.Println("=============================================")
	fmt.Println("   Soirée du réveillon : c'est parti !")
	fmt.Println("=============================================")
	fmt.Println()
	if media != "" {
		fmt.Println("Blind test : dossier trouvé :", media)
	} else {
		fmt.Println("Blind test : dossier « " + mediaName + " » introuvable.")
		fmt.Println("  Mets-le à côté de ce programme ou dans Téléchargements, puis relance.")
	}
	fmt.Printf("Sur cet ordinateur : http://localhost:%d\n", port)
	for _, ip := range lanIPs() {
		fmt.Printf("Adresse wifi pour les téléphones : http://%s:%d\n", ip, port)
	}
	fmt.Println()
	fmt.Println("Laisse cette fenêtre ouverte pendant la soirée (tu peux la réduire).")
	fmt.Println("Si Windows demande l'autorisation pour le pare-feu, coche « Réseaux privés » puis Autoriser.")
	go openBrowser(fmt.Sprintf("http://localhost:%d/", port))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	if err := srv.Serve(ln); err != nil {
		fmt.Println("Erreur :", err)
		fmt.Scanln()
	}
}
