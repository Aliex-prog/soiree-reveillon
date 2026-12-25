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
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

//go:embed web
var webFS embed.FS

const mediaName = "Blind test soirée"

// edition : "" (soirée du 31) ou "noel" (blind test de Noël), fixée à la compilation.
// L'édition de Noël utilise d'autres ports : ses réglages et scores restent séparés de ceux du 31.
var edition = ""

func basePort() int {
	if edition == "noel" {
		return 8051
	}
	return 8031
}

func appTitle() string {
	if edition == "noel" {
		return "Blind test de Noël"
	}
	return "Soirée du réveillon"
}

const version = 17

// Seules les pages servies par ce programme peuvent se connecter (pas un autre site ouvert dans le navigateur).
var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		o := r.Header.Get("Origin")
		if o == "" {
			return true
		}
		u, err := url.Parse(o)
		return err == nil && strings.EqualFold(u.Host, r.Host)
	},
	EnableCompression: false,
}

var codeRe = regexp.MustCompile(`^[a-z0-9]{4,16}$`)
var phoneIDRe = regexp.MustCompile(`^[a-z0-9]{4,16}$`)
var pidRe = regexp.MustCompile(`^[a-z0-9]{6,32}$`)

const maxClients = 300

// isLocal : la connexion vient de cet ordinateur.
func isLocal(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// validPhoneMsg : un téléphone ne peut envoyer que hello / team / buzz, avec un identifiant simple.
func validPhoneMsg(msg []byte) bool {
	if len(msg) > 512 {
		return false
	}
	var m struct {
		ID   string          `json:"id"`
		K    string          `json:"k"`
		Team json.RawMessage `json:"team"`
		B    string          `json:"b"`
	}
	if json.Unmarshal(msg, &m) != nil || !phoneIDRe.MatchString(m.ID) || len(m.B) > 16 {
		return false
	}
	return m.K == "hello" || m.K == "team" || m.K == "buzz"
}

type client struct {
	conn *websocket.Conn
	role string
	code string
	pid  string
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
	hostPid map[string]string // régie active (la plus récente), par code
	oldPids map[string]bool   // régies remplacées : elles ne peuvent plus se reconnecter
}

var h = &hub{clients: map[*client]bool{}, last: map[string][]byte{}, hostPid: map[string]string{}, oldPids: map[string]bool{}}

// claimHost : la régie la plus récente devient la seule active ; les anciennes sont prévenues et coupées.
func (h *hub) claimHost(c *client) bool {
	h.mu.Lock()
	if h.oldPids[c.pid] {
		h.mu.Unlock()
		return false
	}
	var kick []*client
	if cur := h.hostPid[c.code]; cur != "" && cur != c.pid {
		h.oldPids[cur] = true
		for o := range h.clients {
			if o.role == "host" && o.code == c.code && o.pid == cur {
				kick = append(kick, o)
			}
		}
	}
	h.hostPid[c.code] = c.pid
	h.mu.Unlock()
	for _, o := range kick {
		o.send([]byte(`{"k":"replaced"}`))
		o.conn.Close()
	}
	return true
}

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
		if h.hostPid[from.code] != from.pid {
			h.mu.Unlock()
			return
		}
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
	code := r.URL.Query().Get("code")
	if !codeRe.MatchString(code) {
		http.Error(w, "code invalide", http.StatusBadRequest)
		return
	}
	// Seul cet ordinateur peut piloter la soirée ; tout appareil du wifi est un simple buzzer.
	role := "phone"
	pid := r.URL.Query().Get("pid")
	if r.URL.Query().Get("role") == "host" {
		// Seules les pages à jour (avec leur identifiant) peuvent piloter : une vieille page restée ouverte est refusée.
		v, _ := strconv.Atoi(r.URL.Query().Get("v"))
		if !isLocal(r) || v < version || !pidRe.MatchString(pid) {
			http.Error(w, "page périmée : recharge-la", http.StatusConflict)
			return
		}
		role = "host"
	}
	h.mu.Lock()
	n := len(h.clients)
	h.mu.Unlock()
	if n >= maxClients {
		http.Error(w, "trop de connexions", http.StatusServiceUnavailable)
		return
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	if tc, ok := conn.UnderlyingConn().(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	c := &client{conn: conn, role: role, code: code, pid: pid}
	if role == "host" && !h.claimHost(c) {
		c.send([]byte(`{"k":"replaced"}`))
		conn.Close()
		return
	}
	h.add(c)
	defer func() { h.remove(c); conn.Close() }()
	if role == "host" {
		conn.SetReadLimit(64 << 10)
	} else {
		conn.SetReadLimit(1024)
	}
	// Anti-abus : au plus ~20 messages par seconde et par téléphone.
	tokens, lastFill := 20.0, time.Now()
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
		if c.role == "phone" {
			now := time.Now()
			tokens += now.Sub(lastFill).Seconds() * 20
			if tokens > 20 {
				tokens = 20
			}
			lastFill = now
			if tokens < 1 || !validPhoneMsg(msg) {
				continue
			}
			tokens--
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
	for p := basePort(); p < basePort()+10; p++ {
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
	for p := basePort(); p < basePort()+10; p++ {
		l, err := net.Listen("tcp", fmt.Sprintf(":%d", p))
		if err == nil {
			ln, port = l, p
			break
		}
	}
	if ln == nil {
		fmt.Printf("Impossible de démarrer : les ports %d à %d sont déjà utilisés.\n", basePort(), basePort()+9)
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
		json.NewEncoder(w).Encode(map[string]any{"v": version, "edition": edition, "local": true, "ips": lanIPs(), "port": port, "media": media != ""})
	})
	if media != "" {
		mux.Handle("/media/", http.StripPrefix("/media/", http.FileServer(noDirFS{http.Dir(media)})))
	}
	static := http.FileServer(noDirFS{http.FS(sub)})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		static.ServeHTTP(w, r)
	})
	fmt.Println("=============================================")
	fmt.Println("   " + appTitle() + " : c'est parti !")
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
	secure := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hd := w.Header()
		hd.Set("X-Content-Type-Options", "nosniff")
		hd.Set("X-Frame-Options", "SAMEORIGIN")
		hd.Set("Referrer-Policy", "no-referrer")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "méthode refusée", http.StatusMethodNotAllowed)
			return
		}
		mux.ServeHTTP(w, r)
	})
	srv := &http.Server{Handler: secure, ReadHeaderTimeout: 10 * time.Second, MaxHeaderBytes: 32 << 10, IdleTimeout: 2 * time.Minute}
	if err := srv.Serve(ln); err != nil {
		fmt.Println("Erreur :", err)
		fmt.Scanln()
	}
}

// noDirFS : sert les fichiers mais refuse de lister le contenu des dossiers.
type noDirFS struct{ fs http.FileSystem }

func (n noDirFS) Open(name string) (http.File, error) {
	f, err := n.fs.Open(name)
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err == nil && st.IsDir() {
		if idx, err := n.fs.Open(strings.TrimSuffix(name, "/") + "/index.html"); err == nil {
			idx.Close()
			return f, nil
		}
		f.Close()
		return nil, os.ErrNotExist
	}
	return f, nil
}
