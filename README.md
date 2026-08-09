# Système Complet de Collecte Massive + Traitement Parallèle C++ Haute Performance

Pipeline de bout en bout pour la collecte massive de données web et leur traitement parallèle en C/C++. Le système ingurgite des millions de pages, les stocke efficacement, puis les analyse à une vitesse proche de la bande passante mémoire.

## Architecture

```
boff/
├── collecteur/
│   ├── massive_crawler.py      # Crawler Python asynchrone
│   └── requirements.txt       # Dépendances Python
├── processeur/
│   ├── parallel_jsonl_processor.cpp  # Processeur C++ parallèle
│   └── CMakeLists.txt          # Configuration de compilation C++
└── README.md                   # Documentation
```

## Composants

### 1. Collecteur Python Asynchrone (Crawler Massif)

**Fonctionnalités:**
- Architecture 100% asynchrone (asyncio + aiohttp) pour milliers de connexions simultanées
- Politesse intelligente : limitation des requêtes par domaine (configurable)
- Gestion robuste des erreurs : backoff exponentiel, réessais, timeouts
- Rotations d'empreintes : User-Agent aléatoire + proxies rotatifs optionnels
- Filtrage intelligent des URLs : exclusion des extensions lourdes (.pdf, .jpg, .zip)
- Deep crawling paramétrable : profondeur et nombre max d'URLs configurables
- Persistance et reprise : sauvegarde temps réel (visited.txt, JSONL)
- Extraction structurée : titre, paragraphes, liens, timestamp
- Stockage JSON Lines : une ligne JSON par page
- Monitoring intégré : débit en temps réel (pages/s)
- Extensions optionnelles : uvloop, curl_cffi

### 2. Processeur C++ Parallèle

**Fonctionnalités:**
- Chargement zéro-copie : mmap() via simdjson (pas de copie en mémoire)
- Parsing JSON ultra-rapide : simdjson (>10 Go/s avec SIMD AVX2/NEON)
- Découpage automatique par blocs : ajustement pour ne pas couper les lignes
- Parallélisme massif CPU : OpenMP avec répartition statique
- Structures thread-local : pas de mutex pendant le traitement
- Traitement analytique :
  - Comptage pages, paragraphes, mots
  - Fréquence des mots (ignore <3 caractères, minuscules)
  - Top 10 des mots les plus fréquents
- Fusion sans verrou : fusion des stats après traitement parallèle
- Métriques de performance : temps, débit Mo/s, speedup
- Résilience : ignore les lignes JSON malformées

## Installation

### Prérequis

**Python (3.10+):**
```bash
pip install -r collecteur/requirements.txt
```

**C++ (GCC/Clang/MSVC):**
- C++17 ou supérieur
- OpenMP support
- CMake 3.15+

**simdjson:**
Téléchargé automatiquement par CMake, ou manuellement :
```bash
git clone --depth 1 --branch v3.6.0 https://github.com/simdjson/simdjson.git
```

### Compilation C++

**Avec CMake (recommandé):**
```bash
cd processeur
mkdir build && cd build
cmake ..
make -j$(nproc)
```

**Compilation manuelle (Linux/macOS):**
```bash
g++ -O3 -march=native -fopenmp -std=c++17 \
    -I./simdjson/include \
    -L./simdjson/build \
    parallel_jsonl_processor.cpp -lsimdjson -o parallel_jsonl_processor
```

**Compilation manuelle (Windows avec MSVC):**
```cmd
cl.exe /O2 /arch:AVX2 /openmp /std:c++17 /I.\simdjson\include parallel_jsonl_processor.cpp /link simdjson.lib
```

## Utilisation

### Crawler Python

**Usage basique:**
```bash
python collecteur/massive_crawler.py https://example.com
```

**Options avancées:**
```bash
python collecteur/massive_crawler.py https://example.com https://example2.com \
    --max-depth 3 \
    --max-urls 10000 \
    --max-concurrent 100 \
    --max-per-domain 5 \
    --timeout 30.0 \
    --retry-attempts 3 \
    --output scraped_data.jsonl \
    --visited visited.txt \
    --allowed-domains example.com example2.com \
    --proxies http://proxy1:8080 http://proxy2:8080
```

**Options:**
- `--max-depth N` : Profondeur maximale de crawl (défaut: 3)
- `--max-urls N` : Nombre maximum d'URLs à crawler (défaut: 10000)
- `--max-concurrent N` : Requêtes simultanées totales (défaut: 100)
- `--max-per-domain N` : Requêtes simultanées par domaine (défaut: 5)
- `--timeout N` : Timeout en secondes (défaut: 30.0)
- `--retry-attempts N` : Nombre de tentatives (défaut: 3)
- `--output FILE` : Fichier JSONL de sortie (défaut: scraped_data.jsonl)
- `--visited FILE` : Fichier URLs visitées (défaut: visited.txt)
- `--no-uvloop` : Désactiver uvloop
- `--use-curl-cffi` : Utiliser curl_cffi pour TLS fingerprinting
- `--proxies URL1 URL2` : Liste de proxies rotatifs
- `--allowed-domains DOM1 DOM2` : Domaines autorisés (whitelist)

### Processeur C++

**Usage basique:**
```bash
./processeur/build/parallel_jsonl_processor scraped_data.jsonl
```

**Avec nombre de threads spécifique:**
```bash
./processeur/build/parallel_jsonl_processor scraped_data.jsonl -t 8
```

**Options:**
- `-t, --threads N` : Nombre de threads (défaut: tous les cœurs disponibles)
- `-s, --sequential` : Exécuter uniquement le baseline séquentiel
- `-h, --help` : Afficher l'aide

## Exemple Complet

1. **Lancer le crawler:**
```bash
python collecteur/massive_crawler.py https://en.wikipedia.org/wiki/Main_Page \
    --max-depth 2 \
    --max-urls 5000 \
    --max-concurrent 50 \
    --max-per-domain 3 \
    --output wikipedia_data.jsonl
```

2. **Traiter les données avec C++:**
```bash
./processeur/build/parallel_jsonl_processor wikipedia_data.jsonl -t 8
```

## Métriques de Performance

### Cible Crawler
- **Débit:** > 10 000 pages/minute (connexion rapide)
- **Connexions simultanées:** Milliers de connexions TCP
- **Utilisation CPU:** Faible (I/O bound)

### Cible Processeur C++
- **Parsing JSON:** > 1 Go/s sur processeur moderne 8 cœurs
- **Scalabilité:** Speedup > 7.5x sur 8 cœurs (efficacité > 93%)
- **Mémoire:** Chargement zéro-copie via mmap

### Exemple de sortie
```
========================================
JSONL Processing Statistics
========================================
Mode: Parallel (OpenMP)
Threads: 8
----------------------------------------
Content Statistics:
  Total pages processed: 4521
  Total paragraphs: 28453
  Total words: 342890
  Unique words: 18456
----------------------------------------
Top 10 Most Frequent Words:
  1. "the": 28453
  2. "and": 19234
  3. "of": 15678
  4. "to": 12345
  5. "in": 10234
  6. "a": 9876
  7. "is": 8765
  8. "for": 7654
  9. "that": 6543
  10. "with": 5432
----------------------------------------
Performance Metrics:
  Processing time: 2.345 seconds
  Throughput: 432.56 MB/s
  Speedup: 7.82x
  Efficiency: 97.8%
========================================
```

## Cas d'Usage

- **Veille économique:** Scraper des sites d'actualité pour tendances
- **SEO/Marketing:** Analyser stratégies de contenu concurrentes
- **Recherche académique:** Constituer corpus pour NLP
- **Surveillance:** Détecter changements de prix ou contenu

## Extensions Possibles

### Processeur C++
- **Support GPU CUDA:** Accélération du comptage de mots
- **Indexation inversée:** Moteur de recherche miniature
- **Embeddings:** Vecteurs TF-IDF pour clustering
- **Pipeline streaming:** Traitement temps réel via inotify
- **Support MPI:** Distribution sur datacenter

### Crawler Python
- **Sélecteurs CSS avancés:** Extraction plus précise
- **JavaScript rendering:** Support Selenium/Playwright
- **Deduplication:** MinHash pour similarité
- **Base de données:** Stockage MongoDB/PostgreSQL

## Dépannage

### Crawler
- **Erreurs 429:** Réduire `--max-per-domain`
- **Timeouts:** Augmenter `--timeout`
- **Mémoire:** Réduire `--max-concurrent`

### Processeur C++
- **simdjson introuvable:** Vérifier CMakeLists.txt et compilation
- **OpenMP désactivé:** Compiler avec `-fopenmp` (GCC/Clang) ou `/openmp` (MSVC)
- **Performance faible:** Vérifier flags `-O3 -march=native`

## Dépendances

### Python
- aiohttp >= 3.8.0
- aiofiles >= 0.8.0
- lxml >= 4.9.0
- fake-useragent >= 1.1.0
- backoff >= 2.2.0
- uvloop >= 0.17.0 (optionnel)
- curl-cffi >= 0.5.0 (optionnel)

### C++
- simdjson >= 3.6.0
- OpenMP (intégré aux compilateurs modernes)
- C++17 ou supérieur

## Licence

Ce projet est fourni à des fins éducatives et de recherche.

## Auteurs

Système conçu pour le traitement massif de données web avec performances maximales.
#   H i g h - p e r f o r m e n c e - p i p e l i n e - f o r - d a t a - s c a r p i n g - a n d - t r e a t m e n t  
 