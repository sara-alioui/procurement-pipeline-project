"""
Orchestration complète du pipeline de procurement
Exécute toutes les étapes : agrégation, calcul, génération, transfert HDFS
"""

import subprocess
import sys
from datetime import datetime
from pathlib import Path

class ProcurementPipeline:
    
    def __init__(self):
        self.start_time = datetime.now()
        self.steps_completed = 0
        self.total_steps = 6
        
    def print_header(self):
        print(f"""
╔══════════════════════════════════════════════════════════════╗
║          PIPELINE DE PROCUREMENT - EXÉCUTION COMPLÈTE        ║
║          Date: {self.start_time.strftime('%Y-%m-%d %H:%M:%S')}                         ║
╚══════════════════════════════════════════════════════════════╝
        """)
    
    def print_step(self, step_num, description):
        print(f"\n{'='*70}")
        print(f"  ÉTAPE {step_num}/{self.total_steps}: {description}")
        print(f"{'='*70}")
    
    def run_python_script(self, script_path):
        """Exécute un script Python"""
        try:
            result = subprocess.run(
                [sys.executable, script_path],
                capture_output=True,
                text=True,
                check=True
            )
            print(result.stdout)
            if result.stderr:
                print(f"⚠️  Warnings: {result.stderr}")
            return True
        except subprocess.CalledProcessError as e:
            print(f"❌ ERREUR: {e.stderr}")
            return False
    
    def transfer_to_hdfs(self, local_path, hdfs_path, description):
        """Transfère des fichiers vers HDFS"""
        print(f"\n📤 Transfert vers HDFS: {description}")
        
        local_path = Path(local_path)
        if not local_path.exists():
            print(f"⚠️  Chemin local inexistant: {local_path}")
            return False
        
        # Copier vers le conteneur namenode
        tmp_path = f"/tmp/{local_path.name}"
        cmd_cp = f"docker cp {local_path} procurement_namenode:{tmp_path}"
        
        result = subprocess.run(cmd_cp, shell=True, capture_output=True, text=True)
        if result.returncode != 0:
            print(f"❌ Erreur copie vers conteneur: {result.stderr}")
            return False
        
        print(f"   ✓ Copié vers conteneur: {tmp_path}")
        
        # Créer le répertoire HDFS
        cmd_mkdir = f"docker exec procurement_namenode hdfs dfs -mkdir -p {hdfs_path}"
        subprocess.run(cmd_mkdir, shell=True, capture_output=True)
        
        # Transférer vers HDFS
        if local_path.is_dir():
            cmd_put = f"docker exec procurement_namenode hdfs dfs -put -f {tmp_path}/* {hdfs_path}/"
        else:
            cmd_put = f"docker exec procurement_namenode hdfs dfs -put -f {tmp_path} {hdfs_path}/"
        
        result = subprocess.run(cmd_put, shell=True, capture_output=True, text=True)
        if result.returncode != 0:
            print(f"❌ Erreur transfert HDFS: {result.stderr}")
            return False
        
        print(f"   ✓ Transféré vers HDFS: {hdfs_path}")
        return True
    
    def verify_hdfs_content(self, hdfs_path):
        """Vérifie le contenu HDFS"""
        cmd = f"docker exec procurement_namenode hdfs dfs -ls {hdfs_path}"
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        if result.returncode == 0:
            lines = result.stdout.strip().split('\n')
            file_count = len([l for l in lines if l.startswith('-') or l.startswith('d')])
            print(f"   ✓ Contenu vérifié: {file_count} éléments dans {hdfs_path}")
            return True
        return False
    
    def run(self):
        """Exécute le pipeline complet"""
        self.print_header()
        
        # ÉTAPE 1: Agrégation des commandes
        self.print_step(1, "Agrégation des commandes clients")
        if self.run_python_script("scripts/transformation/aggregate_orders.py"):
            self.steps_completed += 1
            
            # Transfert vers HDFS
            if self.transfer_to_hdfs(
                "data/processed/aggregated_orders",
                "/procurement/processed/aggregated_orders",
                "Commandes agrégées"
            ):
                self.verify_hdfs_content("/procurement/processed/aggregated_orders")
        
        # ÉTAPE 2: Calcul du net demand
        self.print_step(2, "Calcul du net demand")
        if self.run_python_script("scripts/transformation/calculate_net_demand.py"):
            self.steps_completed += 1
            
            # Transfert vers HDFS
            if self.transfer_to_hdfs(
                "data/processed/net_demand",
                "/procurement/processed/net_demand",
                "Net demand"
            ):
                self.verify_hdfs_content("/procurement/processed/net_demand")
        
        # ÉTAPE 3: Génération des commandes fournisseurs
        self.print_step(3, "Génération des commandes fournisseurs")
        if self.run_python_script("scripts/transformation/generate_supplier_orders.py"):
            self.steps_completed += 1
            
            # Transfert vers HDFS
            if self.transfer_to_hdfs(
                "data/output/supplier_orders",
                "/procurement/output/supplier_orders",
                "Commandes fournisseurs"
            ):
                self.verify_hdfs_content("/procurement/output/supplier_orders")
        
        # ÉTAPE 4: Vérification finale HDFS
        self.print_step(4, "Vérification de l'architecture HDFS complète")
        cmd = "docker exec procurement_namenode hdfs dfs -du -h /procurement"
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        if result.returncode == 0:
            print(result.stdout)
            self.steps_completed += 1
        
        # ÉTAPE 5: Résumé des fichiers générés
        self.print_step(5, "Résumé des fichiers générés")
        self.print_summary()
        self.steps_completed += 1
        
        # ÉTAPE 6: Statistiques finales
        self.print_step(6, "Statistiques du pipeline")
        self.print_final_stats()
        self.steps_completed += 1
        
        # Résumé final
        self.print_final_summary()
    
    def print_summary(self):
        """Affiche un résumé des fichiers générés"""
        
        # Compter les fichiers locaux
        agg_files = len(list(Path("data/processed/aggregated_orders").glob("*.csv")))
        demand_files = len(list(Path("data/processed/net_demand").glob("*.csv")))
        
        supplier_dirs = list(Path("data/output/supplier_orders").iterdir())
        order_files = sum(len(list(d.glob("*.json"))) for d in supplier_dirs if d.is_dir())
        
        print(f"""
📊 Fichiers générés localement:
   • Commandes agrégées: {agg_files} fichiers
   • Net demand: {demand_files} fichiers
   • Commandes fournisseurs: {order_files} fichiers JSON
        """)
    
    def print_final_stats(self):
        """Affiche les statistiques finales"""
        
        # Lire les statistiques du dernier net_demand
        net_demand_files = sorted(Path("data/processed/net_demand").glob("*.csv"))
        
        total_skus = 0
        total_quantity = 0
        
        for f in net_demand_files:
            import pandas as pd
            df = pd.read_csv(f)
            if len(df) > 0:
                total_skus += len(df)
                total_quantity += df['order_quantity'].sum()
        
        print(f"""
📈 Statistiques du pipeline:
   • Total SKUs commandés: {total_skus}
   • Total unités commandées: {int(total_quantity)}
   • Dates traitées: {len(net_demand_files)}
        """)
    
    def print_final_summary(self):
        """Affiche le résumé final"""
        end_time = datetime.now()
        duration = (end_time - self.start_time).total_seconds()
        
        print(f"""
╔══════════════════════════════════════════════════════════════╗
║                    RÉSUMÉ FINAL                              ║
╠══════════════════════════════════════════════════════════════╣
║  ✅ Étapes complétées: {self.steps_completed}/{self.total_steps}                                ║
║  ⏱️  Durée totale: {duration:.2f} secondes                            ║
║  📅 Date de fin: {end_time.strftime('%Y-%m-%d %H:%M:%S')}                     ║
╠══════════════════════════════════════════════════════════════╣
║  📁 Données stockées dans:                                   ║
║     • Local: data/processed/ et data/output/                 ║
║     • HDFS: /procurement/processed/ et /procurement/output/  ║
╚══════════════════════════════════════════════════════════════╝
        """)
        
        if self.steps_completed == self.total_steps:
            print("\n🎉 PIPELINE EXÉCUTÉ AVEC SUCCÈS ! 🎉\n")
        else:
            print(f"\n⚠️  Pipeline complété avec {self.total_steps - self.steps_completed} erreur(s)\n")

if __name__ == "__main__":
    pipeline = ProcurementPipeline()
    try:
        pipeline.run()
        sys.exit(0)
    except Exception as e:
        print(f"\n❌ ERREUR FATALE: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)